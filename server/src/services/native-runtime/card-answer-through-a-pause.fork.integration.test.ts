// Fork: a person's yes or no on the agent's card comes through a Pause, as their message and their answer to a question do. It waits behind a turn, or
// for a place, when they pause the agent (or the company), or they press it while the agent is paused. Real card, Pause, Resume, Stop, task and company
// routes, lifecycle worker, queue, PostgreSQL, executor and Runner. Only the model is a stand-in: it writes down what each turn gives it. The card and
// the messages are seeded.
import { writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq, ne, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, expect } from "vitest";
import { agents, agentWakeupRequests, issueComments, issues, issueThreadInteractions } from "@paperclipai/db";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { piConversationFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { companyRoutes } from "../../routes/companies.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { createLifecycleDriver } from "../agent-lifecycle-driver.js";
import { createAgentLifecycle, startAgentLifecycle } from "../agent-lifecycle.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../heartbeat/run-admission.js";
import { createToolGatewayService } from "../tool-gateway.js";
import { registerAssignedMcpGateway } from "./assigned-mcp-tools.js";

type Where = "behind a turn" | "for a place" | "in the pause";

describeEmbeddedPostgres("a person's yes or no on a card, and a Pause", () => {
  const open = piConversationFixture();
  let close = async () => {};
  afterEach(async () => { await close(); close = async () => {}; resetProcessRunAdmissionForTests(); });

  /** A task (or a chat) whose agent has put up a card. Runs begin only in `atWork`, `begins` and `goesOn`: the server behind the routes has no model. */
  async function task({ policy = "wake_assignee", chat = false } = {}) {
    const t = await open(chat ? "chat" : undefined), { db, companyId, agentId, issueId, owner } = t;
    // The cases share one database: what an earlier one left open would be served in this one.
    await db.update(issues).set({ status: "cancelled" }).where(and(ne(issues.id, issueId), sql`${issues.conversationAgentId} is null`));
    registerAssignedMcpGateway(db, createToolGatewayService(db));
    closeProcessRunAdmission();
    const storage = createStorageService(createLocalDiskStorageProvider(join(t.root, "http")));
    const app = express().use(express.json(), (req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: owner, companyIds: [companyId], isInstanceAdmin: true } as never;
      next();
    }).use("/api", agentRoutes(db), issueRoutes(db, storage)).use("/api/companies", companyRoutes(db, storage)).use(errorHandler);
    const press = async (path: string, body: object = {}, method: "post" | "patch" = "post") => {
      const answer = await request(app)[method](`/api${path}`).send(body);
      expect(answer.status, `${path}: ${JSON.stringify(answer.body)}`).toBeLessThan(300);
    };
    const [card] = await db.insert(issueThreadInteractions).values({ companyId, issueId, sourceRunId: t.first.id, createdByAgentId: agentId, kind: "request_confirmation",
      status: "pending", continuationPolicy: policy, title: "Publish the ledger?", payload: { version: 1, prompt: "Publish the ledger?", allowDeclineReason: true } }).returning();
    const work = startAgentLifecycle(db, createLifecycleDriver(db, {} as never), () => true);
    close = () => work.stop();
    const settles = (state: "paused" | "ready") => expect.poll(async () => {
      await work.sweep();
      return (await db.select({ state: agents.lifecycleState }).from(agents).where(eq(agents.id, agentId)))[0]!.state;
    }, { timeout: 30_000 }).toBe(state);
    /** What each turn after the first one gave the model. */
    const turns = async () => (await t.inputs()).slice(1).map(text => text.replaceAll("\\", ""));
    /** Runs may begin while this goes on. */
    const served = async (work: () => Promise<unknown>) => {
      resetProcessRunAdmissionForTests();
      try { await work(); } finally { closeProcessRunAdmission(); }
    };
    let ended: Promise<unknown> | undefined, letGo = () => {};
    return { ...t, press, turns,
      answer: (how: "accept" | "reject") => press(`/issues/${issueId}/interactions/${card!.id}/${how}`, how === "reject" ? { reason: "Not yet" } : {}),
      async say(body: string) {
        const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: owner, body }).returning(), commentId = comment!.id;
        await t.heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: owner,
          payload: { issueId, commentId, mutation: "comment" }, contextSnapshot: { issueId, taskId: issueId, wakeCommentId: commentId, source: "issue.comment", wakeReason: "issue_commented",
            ...(chat ? { conversationSessionGeneration: 0 } : {}) } });
        return commentId;
      },
      /** The agent works on a message, and its turn stays open. */
      async atWork() {
        await writeFile(t.mode, "hold");
        await this.say("Check the amber ledger");
        await served(async () => {
          ended = t.drain();
          await expect.poll(async () => (await turns()).length, { timeout: 30_000 }).toBe(1);
        });
        await writeFile(t.mode, "ok");
      },
      /** The run of a message is being prepared. A Pause cuts it off before its turn. */
      async begins(body: string) {
        const id = await this.say(body);
        await served(() => new Promise<void>(begun => {
          t.edits.beforeDispatch = async () => { delete t.edits.beforeDispatch; begun(); await new Promise<void>(resolve => { letGo = resolve; }); };
          ended = t.drain();
        }));
        return id;
      },
      async pause(what: "agent" | "company" = "agent") {
        const pressed = what === "agent" ? press(`/agents/${agentId}/pause`) : press(`/companies/${companyId}`, { status: "paused" }, "patch");
        if (ended) {
          const stopping = (await t.runs()).at(-1)!.id;
          if (what === "company") { await pressed; await work.sweep(); }
          await expect.poll(async () => { const run = (await t.runs()).find(({ id }) => id === stopping)!; return run.status !== "running" || run.resultJson?.startupCancellation || run.resultJson?.pauseTurnStop; }, { timeout: 15_000 }).toBeTruthy();
          letGo();
          await ended;
          ended = undefined;
          // The fixture starts the Runner itself, so it also writes down that this program is gone.
          await appendHeartbeatRunEvent(db, { companyId, agentId, runId: stopping, eventType: "native.local_process_stopped", stream: "system", level: "info", payload: {} });
        }
        await pressed;
        await settles("paused");
      },
      async resume(what: "agent" | "company" = "agent") {
        await (what === "agent" ? press(`/agents/${agentId}/resume`) : press(`/companies/${companyId}`, { status: "active" }, "patch"));
        await settles("ready");
      },
      /** The server looks at what it saved. */
      async looks() {
        // It leaves a request alone that it saw within the last half minute.
        await db.update(agentWakeupRequests).set({ updatedAt: sql`${agentWakeupRequests.updatedAt} - interval '1 minute'` })
          .where(and(eq(agentWakeupRequests.agentId, agentId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
        await t.heartbeat.resumeDeferredExecutionReceipts({ companyId });
      },
      async goesOn() {
        for (let pass = 0; pass < 2; pass++) { await this.looks(); await served(t.drain); }
      },
      /** In how many turns the model was given this yes or no. */
      heard: async (status: "accepted" | "rejected") => (await turns()).filter(text => text.includes(`"id":"${card!.id}","kind":"request_confirmation","status":"${status}"`)
        || text.includes(`"interactionId":"${card!.id}","kind":"request_confirmation","response":{"status":"${status}"`)).length,
      /** In how many turns this message stood as what the turn is for. */
      asked: async (id: string) => (await turns()).filter(text => text.match(/"originCommentIds":\[[^\]]*/)?.[0].includes(id)).length,
    };
  }
  type Task = Awaited<ReturnType<typeof task>>;

  /** They press it, and the agent is paused, in the one order or the other. */
  async function answeredAndPaused(t: Task, how: "accept" | "reject", where: Where, what: "agent" | "company" = "agent") {
    if (where === "behind a turn") await t.atWork();
    if (where !== "in the pause") await t.answer(how);
    await t.pause(what);
    if (where === "in the pause") await t.answer(how);
  }

  realProcessIt.each<["accept" | "reject", Where, string]>([
    ["accept", "behind a turn", "the agent"], ["accept", "for a place", "the agent"], ["accept", "in the pause", "the agent"],
    ["reject", "behind a turn", "the agent"], ["reject", "for a place", "the agent"], ["reject", "in the pause", "the agent"],
    ["accept", "behind a turn", "the agent twice"], ["accept", "for a place", "the agent twice"], ["accept", "in the pause", "the agent twice"],
    ["accept", "behind a turn", "the company"], ["accept", "for a place", "the company"], ["accept", "in the pause", "the company"],
    ["accept", "for a place", "the agent of a chat"], ["accept", "in the pause", "the agent of a chat"],
  ])("%s, %s, they pause %s: the agent hears it once after the Resume", async (how, where, paused) => {
    const t = await task({ chat: paused.endsWith("chat") }), what = paused === "the company" ? "company" : "agent", status = how === "accept" ? "accepted" : "rejected";
    await answeredAndPaused(t, how, where, what);
    await t.goesOn();
    expect(await t.heard(status), "nothing while it is paused").toBe(0);
    await t.resume(what);
    if (paused.endsWith("twice")) {
      // Its run is there and has not begun.
      await t.looks();
      await t.pause(what);
      await t.resume(what);
    }
    await t.goesOn();
    expect(await t.heard(status)).toBe(1);
    const runs = (await t.runs()).length;
    await t.heartbeat.reconcileStrandedAssignedIssues();
    await t.goesOn();
    expect([await t.heard(status), (await t.runs()).length], "and nothing more").toEqual([1, runs]);
  }, 120_000);

  // The first Pause cuts off the start of a message, and another message waits behind the answer. All three go on after the second Resume.
  realProcessIt("the answer leaves out no message that waits beside it", async () => {
    const t = await task();
    const messages = [await t.begins("Check the amber ledger")];
    await t.answer("accept");
    messages.push(await t.say("Check the crimson ledger"));
    await t.pause();
    await t.resume();
    await t.looks();
    await t.pause();
    await t.resume();
    await t.goesOn();
    expect(await Promise.all(messages.map(t.asked)), "each message is asked once").toEqual([1, 1]);
    expect(await t.heard("accepted"), "the yes is there").toBeGreaterThan(0);
  }, 120_000);

  realProcessIt.each<["accept" | "reject", string, Where, string]>([
    ["accept", "none", "behind a turn", "the card starts nothing"], ["accept", "none", "in the pause", "the card starts nothing"],
    ["reject", "wake_assignee_on_accept", "behind a turn", "the card starts nothing on a no"], ["reject", "wake_assignee_on_accept", "in the pause", "the card starts nothing on a no"],
    ["accept", "wake_assignee", "behind a turn", "the agent was taken off the task"], ["accept", "wake_assignee", "for a place", "the agent was taken off the task"],
    ["accept", "wake_assignee", "in the pause", "the agent was taken off the task"],
  ])("%s on a card with %s, %s: nothing starts after the Resume when %s", async (how, policy, where, why) => {
    const t = await task({ policy });
    await answeredAndPaused(t, how, where);
    if (why.includes("taken off")) await t.press(`/issues/${t.issueId}`, { assigneeAgentId: null }, "patch");
    const before = [(await t.runs()).length, (await t.turns()).length];
    await t.resume();
    await t.goesOn();
    expect([(await t.runs()).length, (await t.turns()).length]).toEqual(before);
  }, 120_000);

  // Both presses can meet: the Stop comes before the Pause, while the Pause is being carried out, or after it has stopped the run.
  realProcessIt.each(["before the Pause", "within the Pause", "after the Pause"])("a yes whose run they stop %s starts nothing after the Resume", async when => {
    const t = await task(), pausing = createAgentLifecycle(t.db);
    await t.answer("accept");
    const run = (await t.runs()).at(-1)!, stop = () => t.press(`/heartbeat-runs/${run.id}/cancel`);
    if (when === "within the Pause") await pausing.pauseAgent(t.agentId);
    if (when !== "after the Pause") await stop();
    await t.pause();
    if (when === "after the Pause") await stop();
    await t.resume();
    await t.goesOn();
    expect([await t.heard("accepted"), (await t.runs()).length], "nothing starts").toEqual([0, 2]);
    await t.say("Go on, please.");
    await t.goesOn();
    expect(await t.heard("accepted")).toBe(1);
  }, 120_000);
});

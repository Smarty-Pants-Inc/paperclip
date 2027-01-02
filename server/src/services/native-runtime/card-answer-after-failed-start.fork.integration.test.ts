import { randomUUID } from "node:crypto";
import { readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, asc, eq, isNull, ne, or, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect } from "vitest";
import { agentWakeupRequests, agents, authUsers, companyMemberships, heartbeatRuns, issueComments, issueQuestionResponseDeliveries, issues } from "@paperclipai/db";
import { describeEmbeddedPostgres, realProcessIt as nativeTest } from "../../__tests__/helpers/native-restart.js";
import { piConversationFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";
import { inParts } from "../../__tests__/helpers/test-parts.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { readBoardQueuedComments } from "../../modules/wake-queue/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { issueRoutes } from "../../routes/issues.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../heartbeat/run-admission.js";
import { issueThreadInteractionService } from "../issue-thread-interactions.js";
import { questionResponseDeliveryService } from "../question-response-delivery.js";
import { taskInterruptionPresentation } from "../task-interruption-presentation.js";

const realProcessIt = inParts(nativeTest, 4);

// Fork: a person answers a card, and the start for that answer falls before anything went to the model. Real queue, worker, executor and
// Runner; only the model is a stand-in. The start is broken where a machine without room breaks it.
describeEmbeddedPostgres("a card answer whose own start failed", () => {
  const open = piConversationFixture();

  /** The agent has asked in its first turn, which is over. The next `falls` starts fail. */
  async function asked(where: "task" | "chat", falls: number) {
    const t = await open(where === "chat" ? "chat" : undefined), ben = randomUUID(), ada = t.owner, word = `CEDAR${randomUUID().slice(0, 6)}`;
    // The cases before this one are over. Else the servers go on with their tasks in here.
    await t.db.update(issues).set({ status: "done", completedAt: new Date() }).where(and(eq(issues.companyId, t.companyId), ne(issues.id, t.issueId), isNull(issues.conversationAgentId)));
    await t.db.insert(authUsers).values({ id: ben, name: "Ben", email: `${ben}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: ben, principalType: "user", status: "active", membershipRole: "admin" });
    const issue = { companyId: t.companyId, id: t.issueId }, cards = issueThreadInteractionService(t.db), during: { lastFall?: () => Promise<unknown> } = {};
    let starts = 0;
    t.edits.beforeDispatch = async () => {
      if (++starts > falls) return;
      if (starts === falls) await during.lastFall?.();
      throw new Error("no room on this machine");
    };
    const card = await cards.create(issue, { kind: "ask_user_questions", continuationPolicy: "wake_assignee", sourceRunId: t.first.id,
      payload: { version: 1, questions: [{ id: "tree", prompt: "Which tree?", selectionMode: "single", required: true,
        options: [{ id: "a", label: "Another" }, { id: "own", label: "My own words", freeText: true }] }] } }, { agentId: t.agentId, runId: t.first.id });
    const task = async () => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!;
    return { ...t, ada, ben, during,
      answer: async (deliver = true) => {
        await cards.answerQuestions(issue, card.id, { answers: [{ questionId: "tree", optionIds: [], otherText: word }] }, { userId: ada });
        if (deliver) await questionResponseDeliveryService(t.db, { heartbeat: t.heartbeat }).deliver(card.id);
        return card.id;
      },
      say: async (person: string, body: string, agentId = t.agentId) => {
        // As the board's own route: a person's words open a finished task again.
        await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(and(eq(issues.id, t.issueId), eq(issues.status, "done")));
        const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: person, body }).returning();
        await t.heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user",
          requestedByActorId: person, payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
          contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
      },
      /** What the servers do by themselves, until nothing more happens. */
      settle: async () => {
        for (let pass = 0; pass < 3; pass++) {
          await t.drain();
          await t.heartbeat.promoteDueScheduledRetries();
          await t.heartbeat.reconcileStrandedAssignedIssues();
          await t.heartbeat.resumeDeferredExecutionReceipts({});
        }
        await t.drain();
      },
      /** The runs after the one that asked: how each ended, and for whom. */
      later: async () => (await t.runs()).slice(1).map(run => [run.status, run.responsibleUserId === ben ? "Ben" : "Ada"]),
      /** Each turn after the one that asked, whichever agent had it: for whom it worked, and whether the model read the answer in it. */
      turns: async () => {
        const runs = await t.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.status, "succeeded"),
          sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${t.issueId}`)).orderBy(asc(heartbeatRuns.startedAt));
        const texts = (await t.inputs()).slice(1), later = runs.filter(run => run.id !== t.first.id);
        expect(texts).toHaveLength(later.length);
        return later.map((run, i) => `${run.responsibleUserId === ben ? "Ben" : "Ada"}${texts[i]!.includes(word) ? ": answer" : ""}`);
      },
      /** For each turn after the one that asked: did the model read the answer in it? */
      heard: async () => (await t.inputs()).slice(1).map(text => text.includes(word)),
      delivery: async () => (await t.db.select().from(issueQuestionResponseDeliveries).where(eq(issueQuestionResponseDeliveries.interactionId, card.id)))[0]!,
      wakes: () => t.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, t.companyId),
        eq(agentWakeupRequests.idempotencyKey, `question-response:${card.id}`))).orderBy(asc(agentWakeupRequests.requestedAt)),
      /** What waits for the next message, as the page shows it above the input box. */
      saved: async (person = ada) => {
        const queue = await readBoardQueuedComments({ executor: t.db, issue: await task(), activeRun: null,
          actor: { actorType: "user", actorId: person, agentId: null, agentApiKeyId: null, runId: null } });
        return { message: queue.executionWait?.message, entries: queue.entries.map(entry => entry.comment.id === card.id ? "the answer" : entry.comment.body) };
      },
      page: async () => taskInterruptionPresentation(t.db, await task()) };
  }

  for (const where of ["task", "chat"] as const) {
    realProcessIt(`${where}: one failed start is made up for by itself, and the agent reads the answer in one turn`, async () => {
      const t = await asked(where, 1);
      await t.answer();
      await t.settle();
      expect(await t.later()).toEqual([["failed", "Ada"], ["succeeded", "Ada"]]);
      expect(await t.heard()).toEqual([true]);
      expect(await t.delivery()).toMatchObject({ status: "delivered", targetRunId: (await t.runs())[2]!.id });
      expect(await t.wakes()).toMatchObject([{ status: "completed", runId: (await t.runs())[2]!.id }]);
      await t.say(t.ada, "And one more thing");
      await t.settle();
      expect(await t.heard()).toEqual([true, false]);
    }, 240_000);

    realProcessIt(`${where}: after two failed starts it is shown as saved, with a Retry, and comes along with the next message`, async () => {
      const t = await asked(where, 2);
      await t.answer();
      await t.settle();
      expect(await t.later(), "no third start by itself").toEqual([["failed", "Ada"], ["failed", "Ada"]]);
      expect(await t.saved()).toEqual({ message: "Your answer is saved. The agent gets it when you send a message or continue the task.", entries: ["the answer"] });
      expect(await t.page()).toMatchObject({ state: "failed", canRetry: true });
      await t.say(t.ada, "Go on, please");
      await t.settle();
      expect(await t.heard()).toEqual([true]);
      expect((await t.delivery()).status).toBe("delivered");
      expect((await t.saved()).message).toBeUndefined();
    }, 240_000);
  }

  realProcessIt("a colleague's turn isn't given the answer, and its author's next message brings it", async () => {
    const t = await asked("task", 2);
    // Ben writes while the second start falls: his turn is the next one.
    t.during.lastFall = () => t.say(t.ben, "Ben asks something else");
    await t.answer();
    await t.settle();
    expect(await t.later()).toEqual([["failed", "Ada"], ["failed", "Ada"], ["succeeded", "Ben"]]);
    expect(await t.heard(), "Ben's turn, with Ben's access").toEqual([false]);
    expect((await t.saved()).entries).toEqual(["the answer"]);
    await t.say(t.ada, "Go on, please");
    await t.settle();
    expect(await t.heard()).toEqual([false, true]);
  }, 240_000);

  // The server before this one kept such an answer in its wake: held by a Stop, or waiting after two failed starts.
  realProcessIt.each(["heldByPersonStop", "answer_waiting"])("what the server before this one had saved (%s) comes along with the next message", async kept => {
    const t = await asked("task", 0), stopped = kept === "heldByPersonStop";
    const card = await t.answer(false);
    await t.db.update(issueQuestionResponseDeliveries).set({ status: "fallback_queued", deliveryMode: "wake_fallback" }).where(eq(issueQuestionResponseDeliveries.interactionId, card));
    await t.db.insert(agentWakeupRequests).values({ companyId: t.companyId, agentId: t.agentId, source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: t.ada, idempotencyKey: `question-response:${card}`, status: stopped ? "cancelled" : "deferred_issue_execution",
      payload: { issueId: t.issueId, mutation: "interaction", interactionId: card, interactionKind: "ask_user_questions", interactionStatus: "answered", sourceRunId: t.first.id,
        ...(stopped ? { [kept]: t.first.id } : { answerRetryOfRunId: t.first.id, preDispatchInputOnly: true, executionWait: { reason: kept, message: "The agent couldn't start. Your answer is saved for the next turn." } }) } });
    await t.settle();
    expect(await t.heard(), "nothing starts by itself").toEqual([]);
    await t.say(t.ada, "Go on, please");
    await t.settle();
    expect(await t.heard()).toEqual([true]);
    expect((await t.delivery()).status).toBe("delivered");
    expect((await t.wakes())[0]!.status).toBe("coalesced");
  }, 240_000);

  type Asked = Awaited<ReturnType<typeof asked>>;
  /** What somebody changes on the page, through the real route. Its own heartbeat starts nothing here: the fixture's does, with its Runner. */
  async function change(t: Asked, body: Record<string, unknown>, person = t.ada) {
    closeProcessRunAdmission();
    try {
      const app = express().use(express.json(), (req, _res, next) => {
        req.actor = { type: "board", source: "session", userId: person, companyIds: [t.companyId], isInstanceAdmin: false,
          memberships: [{ companyId: t.companyId, status: "active", membershipRole: "owner" }] } as never;
        next();
      }).use("/api", issueRoutes(t.db, {} as never, {})).use(errorHandler);
      expect((await request(app).patch(`/api/issues/${t.issueId}`).send(body)).status).toBe(200);
      await new Promise(resolve => setTimeout(resolve, 1500));
    } finally { resetProcessRunAdmissionForTests(); }
  }
  /** Her Stop, as the page sends it. */
  async function pressStop(t: Asked, runId: string) {
    const app = express().use(express.json(), (req, _res, next) => {
      req.actor = { type: "board", userId: t.ada, companyIds: [t.companyId], source: "local_implicit" } as never;
      next();
    }).use("/api", agentRoutes(t.db as never, {} as never));
    await expect.poll(async () => (await request(app).post(`/api/heartbeat-runs/${runId}/cancel`).send({})).status, { timeout: 10_000, interval: 200 }).toBe(200);
  }
  /** The answer is given, `falls` starts fail, and the next one waits for a free place. `before`: what happens while the line stands still. */
  async function inLine(falls: number, before?: (t: Asked) => Promise<unknown>) {
    const t = await asked("task", falls), fall = t.edits.beforeDispatch!;
    t.edits.holdClaim = falls === 0;
    t.edits.beforeDispatch = async () => { t.edits.holdClaim = true; await fall(); };
    await before?.(t);
    await t.answer();
    await t.settle();
    return { ...t, free: () => { t.edits.holdClaim = false; t.edits.beforeDispatch = async () => undefined; } };
  }
  async function anotherAgent(t: Asked) {
    const id = randomUUID(), [first] = await t.db.select().from(agents).where(eq(agents.id, t.agentId));
    await t.db.insert(agents).values({ id, companyId: t.companyId, name: "Second", role: "engineer", status: "active", adapterType: first!.adapterType,
      adapterConfig: first!.adapterConfig, runtimeConfig: {}, permissions: {} });
    return id;
  }

  // Parking a task and handing it over cancel the answer's start. Neither is a start that failed.
  realProcessIt.each([0, 1])("parked while the answer waits in line, after %i failed starts: the next turn has the answer, once", async falls => {
    const t = await inLine(falls);
    await change(t, { status: "backlog" });
    t.free();
    await t.settle();
    expect(await t.heard(), "a parked task rests").toEqual([]);
    expect(await t.saved(), "the page says so meanwhile").toEqual({ message: "Your answer is saved. The agent gets it when you send a message or continue the task.", entries: ["the answer"] });
    await change(t, { status: "in_progress" });
    await t.settle();
    expect(await t.heard()).toEqual([true]);
    expect((await t.delivery()).status).toBe("delivered");
    expect((await t.saved()).entries).toEqual([]);
  }, 240_000);

  realProcessIt("parked while the answer's start fails: the next turn has the answer", async () => {
    const t = await asked("task", 1);
    t.during.lastFall = () => change(t, { status: "backlog" });
    await t.answer();
    await t.settle();
    expect(await t.heard(), "a parked task rests").toEqual([]);
    await change(t, { status: "in_progress" });
    await t.settle();
    expect(await t.heard()).toEqual([true]);
  }, 240_000);

  realProcessIt("parked, and taken up again with a message: that turn brings the answer", async () => {
    const t = await inLine(0);
    await change(t, { status: "backlog" });
    t.free();
    await t.settle();
    await change(t, { status: "in_progress", comment: "Go on, please" });
    await t.settle();
    expect(await t.heard()).toEqual([true]);
    expect(await t.delivery()).toMatchObject({ status: "delivered", targetRunId: (await t.runs()).at(-1)!.id });
  }, 240_000);

  realProcessIt("two cards answered one after the other, and then parked: the next turns have both answers", async () => {
    const t = await inLine(0), issue = { companyId: t.companyId, id: t.issueId }, cards = issueThreadInteractionService(t.db);
    const other = await cards.create(issue, { kind: "ask_user_questions", continuationPolicy: "wake_assignee", sourceRunId: t.first.id,
      payload: { version: 1, questions: [{ id: "bird", prompt: "Which bird?", selectionMode: "single", required: true,
        options: [{ id: "a", label: "Another" }, { id: "own", label: "My own words", freeText: true }] }] } }, { agentId: t.agentId, runId: t.first.id });
    await cards.answerQuestions(issue, other.id, { answers: [{ questionId: "bird", optionIds: [], otherText: "HERON" }] }, { userId: t.ada });
    await questionResponseDeliveryService(t.db, { heartbeat: t.heartbeat }).deliver(other.id);
    await t.settle();
    await change(t, { status: "backlog" });
    t.free();
    await t.settle();
    expect(await t.heard(), "a parked task rests").toEqual([]);
    await change(t, { status: "in_progress" });
    await t.settle();
    const texts = (await t.inputs()).slice(1);
    expect(texts.filter(text => text.includes("HERON"))).toHaveLength(1);
    expect((await t.heard()).filter(Boolean)).toHaveLength(1);
  }, 240_000);

  realProcessIt("parked, and a colleague writes on it: his turn isn't given the answer, and its author's next message brings it", async () => {
    const t = await inLine(0);
    await change(t, { status: "backlog" });
    t.free();
    await t.settle();
    await change(t, { status: "in_progress", comment: "Ben asks something else" }, t.ben);
    await t.settle();
    const later = await t.later(), heard = await t.heard();
    expect(later.at(-1)).toEqual(["succeeded", "Ben"]);
    expect(heard).toEqual([false]);
    await t.say(t.ada, "Go on, please");
    await t.settle();
    expect(await t.heard()).toEqual([false, true]);
  }, 240_000);

  realProcessIt.each([0, 1])("handed to another agent while the answer waits in line, after %i failed starts: he gets it without another word", async falls => {
    const t = await inLine(falls), second = await anotherAgent(t);
    await change(t, { assigneeAgentId: second });
    t.free();
    await t.settle();
    expect((await t.heard()).filter(Boolean)).toHaveLength(1);
  }, 240_000);

  realProcessIt.each([1, 2])("handed to another agent while the answer's start %i is being prepared: he gets it without another word", async falls => {
    const t = await asked("task", falls), second = await anotherAgent(t);
    t.during.lastFall = () => change(t, { assigneeAgentId: second });
    await t.answer();
    await t.settle();
    expect((await t.heard()).filter(Boolean)).toHaveLength(1);
  }, 240_000);

  realProcessIt("she takes the task over after one failed start and gives it back: the agent gets the answer without another word", async () => {
    const t = await inLine(1);
    await change(t, { assigneeAgentId: null, assigneeUserId: t.ada });
    t.free();
    await t.settle();
    expect(await t.heard(), "it's hers").toEqual([]);
    await change(t, { assigneeAgentId: t.agentId, assigneeUserId: null });
    await t.settle();
    expect((await t.heard()).filter(Boolean)).toHaveLength(1);
  }, 240_000);

  /** Her answer's start was called off because she parked the task. */
  async function parked(falls: number, before?: (t: Asked) => Promise<unknown>) {
    const t = await inLine(falls, before), second = await anotherAgent(t);
    await change(t, { status: "backlog" });
    t.free();
    await t.settle();
    return { ...t, second, answered: async () => (await t.turns()).filter(turn => turn.endsWith("answer")) };
  }

  realProcessIt("parked, and the start falls once she has taken it up: the server's next one has the answer, once", async () => {
    const t = await parked(0);
    let fell = false;
    t.edits.beforeDispatch = async () => { if (!fell) { fell = true; throw new Error("no room on this machine"); } };
    await change(t, { status: "in_progress" });
    await t.settle();
    expect(fell).toBe(true);
    expect(await t.answered()).toEqual(["Ada: answer"]);
  }, 240_000);

  realProcessIt("parked, taken up, and stopped before the turn began: a Stop holds the answer until her next message", async () => {
    const t = await parked(0);
    t.edits.holdClaim = true;
    await change(t, { status: "in_progress" });
    await t.settle();
    const start = (await t.runs()).at(-1)!;
    expect(start.status).toBe("queued");
    await pressStop(t, start.id);
    t.edits.holdClaim = false;
    await t.settle();
    await change(t, { status: "backlog" });
    await change(t, { status: "in_progress" });
    await t.settle();
    expect(await t.answered()).toEqual([]);
    expect((await t.saved()).entries).toContain("the answer");
    await t.say(t.ada, "Go on, please");
    await t.settle();
    expect(await t.answered()).toEqual(["Ada: answer"]);
  }, 240_000);

  realProcessIt("parked, taken up, and parked again before the turn began: the answer still comes once", async () => {
    const t = await parked(0);
    t.edits.holdClaim = true;
    await change(t, { status: "in_progress" });
    await t.settle();
    await change(t, { status: "backlog" });
    t.edits.holdClaim = false;
    await t.settle();
    await change(t, { status: "in_progress" });
    await t.settle();
    expect(await t.answered()).toEqual(["Ada: answer"]);
  }, 240_000);

  // Given to another agent while it's parked: the answer stays hers, and is saved until she is back.
  realProcessIt.each([0, 1])("parked after %i failed starts, and a colleague gives it to another agent with a message: her next message brings the answer", async falls => {
    const t = await parked(falls);
    await change(t, { assigneeAgentId: t.second, status: "in_progress", comment: "Ben asks something else" }, t.ben);
    await t.settle();
    expect(await t.turns()).toEqual(["Ben"]);
    expect((await t.saved()).entries).toEqual(["the answer"]);
    await t.say(t.ada, "Go on, please", t.second);
    await t.settle();
    expect(await t.turns()).toEqual(["Ben", "Ada: answer"]);
    expect((await t.delivery()).status).toBe("delivered");
  }, 240_000);

  realProcessIt("parked, given to another agent by her and then to a third, and a colleague takes it up with a message: the same", async () => {
    const t = await parked(0), third = await anotherAgent(t);
    await change(t, { assigneeAgentId: t.second });
    await t.settle();
    await change(t, { assigneeAgentId: third });
    await t.settle();
    expect(await t.turns(), "a parked task rests").toEqual([]);
    await change(t, { status: "in_progress", comment: "Ben asks something else" }, t.ben);
    await t.settle();
    expect(await t.turns()).toEqual(["Ben"]);
    await t.say(t.ada, "Go on, please", third);
    await t.settle();
    expect(await t.turns()).toEqual(["Ben", "Ada: answer"]);
  }, 240_000);

  realProcessIt.each([0, 1])("parked after %i failed starts, given to another agent and taken up by her: he gets the answer without another word, once", async falls => {
    const t = await parked(falls);
    await change(t, { assigneeAgentId: t.second });
    await t.settle();
    await change(t, { status: "in_progress" });
    await t.settle();
    expect(await t.answered()).toEqual(["Ada: answer"]);
  }, 240_000);

  realProcessIt.each([0, 1])("parked after %i failed starts, taken over by her and given back: the agent gets the answer without another word, once", async falls => {
    const t = await parked(falls);
    await change(t, { assigneeAgentId: null, assigneeUserId: t.ada, status: "in_progress" });
    await t.settle();
    expect(await t.turns(), "it's hers").toEqual([]);
    await change(t, { assigneeAgentId: t.agentId, assigneeUserId: null });
    await t.settle();
    expect(await t.answered()).toEqual(["Ada: answer"]);
  }, 240_000);

  /** The answer went along to another agent. His first turn is over, and the answer's start waits in line there when she parks the task. */
  async function parkedAtTheSecond() {
    const t = await inLine(0), second = await anotherAgent(t);
    await change(t, { assigneeAgentId: second });
    t.edits.holdClaim = false;
    t.edits.beforeDispatch = async () => { t.edits.holdClaim = true; };
    await t.settle();
    expect(await t.turns()).toEqual(["Ada"]);
    await change(t, { status: "backlog" });
    t.free();
    await t.settle();
    expect(await t.turns(), "a parked task rests").toEqual(["Ada"]);
    return { ...t, second };
  }

  realProcessIt("given to another agent and parked there: her next turn has the answer, once", async () => {
    const t = await parkedAtTheSecond();
    await change(t, { status: "in_progress" });
    await t.settle();
    expect((await t.turns()).filter(turn => turn.endsWith("answer"))).toEqual(["Ada: answer"]);
    expect((await t.delivery()).status).toBe("delivered");
  }, 240_000);

  realProcessIt("given to another agent and parked there, and a colleague takes it up with a message: his turn isn't given the answer, and her next message brings it", async () => {
    const t = await parkedAtTheSecond();
    await change(t, { status: "in_progress", comment: "Ben asks something else" }, t.ben);
    await t.settle();
    expect(await t.turns()).toEqual(["Ada", "Ben"]);
    await t.say(t.ada, "Go on, please", t.second);
    await t.settle();
    expect(await t.turns()).toEqual(["Ada", "Ben", "Ada: answer"]);
  }, 240_000);

  /** The starts of this agent that were made for an answer, or that were given one to take along. */
  const startsFor = (t: Asked, agentId: string) => t.db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, agentId),
    or(sql`${heartbeatRuns.contextSnapshot} ? 'interactionId'`, sql`${heartbeatRuns.contextSnapshot}#>'{firstTurnQueuedInput,answers}' is not null`)));

  realProcessIt("parked, taken up, and given to another agent after the turn that had the answer: nothing goes along a second time", async () => {
    const t = await parked(0);
    await change(t, { status: "in_progress" });
    await t.settle();
    expect(await t.turns()).toEqual(["Ada: answer"]);
    await change(t, { assigneeAgentId: t.second, status: "in_progress" });
    await t.settle();
    expect(await startsFor(t, t.second)).toEqual([]);
  }, 240_000);

  realProcessIt("the same while the answer to a second card waited behind that turn", async () => {
    const t = await parked(0), issue = { companyId: t.companyId, id: t.issueId }, cards = issueThreadInteractionService(t.db);
    const other = await cards.create(issue, { kind: "ask_user_questions", continuationPolicy: "wake_assignee", sourceRunId: t.first.id,
      payload: { version: 1, questions: [{ id: "bird", prompt: "Which bird?", selectionMode: "single", required: true,
        options: [{ id: "a", label: "Another" }, { id: "own", label: "My own words", freeText: true }] }] } }, { agentId: t.agentId, runId: t.first.id });
    t.edits.holdClaim = true;
    await change(t, { status: "in_progress" });
    await t.settle();
    await cards.answerQuestions(issue, other.id, { answers: [{ questionId: "bird", optionIds: [], otherText: "HERON" }] }, { userId: t.ada });
    await questionResponseDeliveryService(t.db, { heartbeat: t.heartbeat }).deliver(other.id);
    await t.settle();
    t.edits.holdClaim = false;
    await t.settle();
    expect((await t.turns())[0]).toBe("Ada: answer");
    expect((await t.delivery()).status).toBe("delivered");
    await change(t, { assigneeAgentId: t.second, status: "in_progress" });
    await t.settle();
    expect(await startsFor(t, t.second)).toEqual([]);
  }, 240_000);

  realProcessIt.each(["done", "cancelled"])("parked, set to %s, given to another agent, and opened again by a colleague with a message: his turn isn't given the answer, and her next message brings it", async status => {
    const t = await parked(0);
    await change(t, { status });
    await t.settle();
    await change(t, { assigneeAgentId: t.second }, t.ben);
    await t.settle();
    await change(t, { status: "in_progress", comment: "Ben asks something else" }, t.ben);
    await t.settle();
    expect(await t.turns()).toEqual(["Ben"]);
    await t.say(t.ada, "Go on, please", t.second);
    await t.settle();
    expect(await t.turns()).toEqual(["Ben", "Ada: answer"]);
  }, 240_000);

  realProcessIt("parked, taken up and given on, with an agent that runs as claude_local: its turn has the answer, and nothing goes along a second time", async () => {
    const t = await asked("task", 0), second = await anotherAgent(t), seen = join(t.root, "claude-inputs"), command = join(t.root, "claude");
    const line = (value: unknown) => `console.log(${JSON.stringify(JSON.stringify(value))});\n`, session_id = "11111111-1111-4111-8111-111111111111";
    await writeFile(seen, "");
    await writeFile(command, `#!/usr/bin/env node
if (process.argv.includes("--version")) { console.log("2.1.286 (Claude Code)"); process.exit(0); }
const fs = require("node:fs");
fs.appendFileSync(${JSON.stringify(seen)}, fs.readFileSync(0, "utf8"));
` + line({ type: "system", subtype: "init", session_id, model: "claude-x" })
      + line({ type: "assistant", session_id, message: { id: "m", role: "assistant", content: [{ type: "text", text: "Done." }] } })
      + line({ type: "result", subtype: "success", is_error: false, result: "Done.", session_id, usage: { input_tokens: 10, output_tokens: 5 } }), { mode: 0o755 });
    await t.db.update(agents).set({ adapterType: "claude_local", adapterConfig: { command, engine: "cli", model: "claude-x" } }).where(eq(agents.id, t.agentId));
    t.edits.holdClaim = true;
    await t.answer();
    await t.settle();
    await change(t, { status: "backlog" });
    t.edits.holdClaim = false;
    await t.settle();
    expect(await readFile(seen, "utf8"), "a parked task rests").toBe("");
    await change(t, { status: "in_progress" });
    await t.settle();
    expect(await readFile(seen, "utf8"), "the first agent has had the answer").toContain("CEDAR");
    await change(t, { assigneeAgentId: second, status: "in_progress" });
    await t.settle();
    expect(await startsFor(t, second), "the second agent isn't started for the same answer").toEqual([]);
  }, 240_000);

  // A start can be put in line for her and open for him, or the other way round: whom the turn works for counts when it goes out.
  /** Ben's turn isn't given her answer, and her next message brings it. */
  async function staysHers(t: Asked) {
    expect((await t.turns()).filter(turn => turn.startsWith("Ben")), "Ben's turns, with Ben's access").not.toContain("Ben: answer");
    await t.say(t.ada, "Go on, please");
    await t.settle();
    expect((await t.turns()).find(turn => turn.endsWith("answer"))).toBe("Ada: answer");
    expect((await t.delivery()).status).toBe("delivered");
  }
  /** Parked, and Ben takes it up with a message. His turn isn't given her answer: so far all is well. */
  async function afterBensTurn() {
    const t = await parked(0);
    await change(t, { status: "in_progress", comment: "Ben asks something else" }, t.ben);
    await t.settle();
    expect(await t.turns()).toEqual(["Ben"]);
    await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
    return t;
  }

  realProcessIt("after Ben's turn, another agent's word starts the next one: it goes on for Ben", async () => {
    const t = await afterBensTurn();
    const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "agent", authorAgentId: t.second, body: "The numbers are in" }).returning();
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "agent", requestedByActorId: t.second,
      payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
    await t.settle();
    await staysHers(t);
  }, 240_000);

  realProcessIt("after Ben's turn, she parks it again and takes it up: it goes on for Ben", async () => {
    const t = await afterBensTurn();
    await change(t, { status: "backlog" });
    await change(t, { status: "in_progress" });
    await t.settle();
    await staysHers(t);
  }, 240_000);

  realProcessIt("she takes it up, and Ben writes while that start waits for a free place: his message joins it", async () => {
    const t = await parked(0);
    t.edits.holdClaim = true;
    await change(t, { status: "in_progress" });
    await t.settle();
    await t.say(t.ben, "Ben asks something else");
    await t.settle();
    t.edits.holdClaim = false;
    await t.settle();
    await staysHers(t);
  }, 240_000);

  realProcessIt("the start for Ben's message fell, and she parks the task and takes it up: his message joins her start", async () => {
    const t = await parked(0);
    t.edits.beforeDispatch = async () => { throw new Error("no room on this machine"); };
    await change(t, { status: "in_progress", comment: "Ben asks something else" }, t.ben);
    await t.drain();
    await change(t, { status: "backlog" });
    t.edits.beforeDispatch = async () => undefined;
    await change(t, { status: "in_progress" });
    await t.settle();
    await staysHers(t);
  }, 240_000);

  // The other way round, and on the parent too: the start is admitted for Ben, who answers for the task, and opens for Ada, whom the turns go on for.
  realProcessIt("the task is Ben's and its turns go on for Ada: her turn has her answer", async () => {
    const t = await inLine(0, async t => { await t.db.update(issues).set({ responsibleUserId: t.ben }).where(eq(issues.id, t.issueId)); });
    await change(t, { status: "backlog" });
    t.free();
    await t.settle();
    await change(t, { status: "in_progress" });
    await t.settle();
    expect(await t.turns()).toEqual(["Ada: answer"]);
  }, 240_000);
});

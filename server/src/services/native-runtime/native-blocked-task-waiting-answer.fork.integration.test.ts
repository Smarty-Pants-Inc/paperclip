// Fork: a person's answer to a card that has to wait before its run can start: behind another run, or while the agent is
// paused. It starts from the line later, on a task that another open task still blocks, and has to be let in then as an
// answer that starts at once is. Real queue, worker, PostgreSQL, executor and Runner. Only the provider is a stand-in.
import { randomUUID } from "node:crypto";
import { and, eq, isNull } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { agents, agentWakeupRequests, heartbeatRunEvents, issueComments, issueQuestionResponseDeliveries, issueRelations, issues, issueThreadInteractions } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { issueRoutes } from "../../routes/issues.js";
import { ANSWER_COMES_NEXT } from "../answers-not-brought.fork.js";
import { PersistedExecutionWaitRefusal } from "../deferred-execution-wait.js";
import { issueThreadInteractionService } from "../issue-thread-interactions.js";
import { questionResponseDeliveryService } from "../question-response-delivery.js";
import { applyTaskDrain, computeTaskDrain, stopTaskDrain } from "../task-admission.js";

describeEmbeddedPostgres("a card answered on a blocked task, when the answer has to wait for its run", () => {
  // Close the warm box before the fixture closes this test's database connections.
  afterEach(async () => { stopTaskDrain(); await t?.close(); });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = realProcessIt;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  let worker: ReturnType<typeof questionResponseDeliveryService>;
  beforeEach(async () => {
    expect(boxSupported, "requires the native test box").toBe(true);
    t = await refusingSandboxTask(fixture);
    worker = questionResponseDeliveryService(t.db, { heartbeat: t.heartbeat });
  });

  const setTask = (status: "in_progress" | "blocked") => t.db.update(issues).set({ status, completedAt: null }).where(eq(issues.id, t.issueId));
  const setAgent = (status: "active" | "paused") => t.db.update(agents).set({ status }).where(eq(agents.id, t.agentId));
  /** The first turn is over. Then another open task blocks this one. */
  async function blockedTask(fromComment = false) {
    if (fromComment) await t.say("Check March.");
    const [first] = fromComment ? await t.drain() : await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    const blocker = randomUUID();
    await t.db.insert(issues).values({ id: blocker, companyId: t.companyId, title: "Close March", status: "in_progress", responsibleUserId: t.owner });
    await t.db.insert(issueRelations).values({ companyId: t.companyId, issueId: blocker, relatedIssueId: t.issueId, type: "blocks" });
    await setTask("blocked");
    return { first: first!, blocker };
  }
  const comment = async (body: string, skipIssueComment = false) => {
    const [row] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: t.owner, body }).returning();
    return t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: t.owner, payload: { issueId: t.issueId, commentId: row!.id, mutation: "comment" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, skipIssueComment, wakeCommentId: row!.id, source: "issue.comment", wakeReason: "issue_commented" } });
  };
  const months = new Map<string, string>();
  async function ask(sourceRunId: string, month = "april") {
    const cards = issueThreadInteractionService(t.db);
    const issue = { companyId: t.companyId, id: t.issueId };
    const card = await cards.create(issue, { kind: "ask_user_questions", title: month, continuationPolicy: "wake_assignee", sourceRunId,
      payload: { version: 1, questions: [{ id: "months", prompt: "Which month next?", selectionMode: "single", required: true,
        options: [{ id: month, label: month }, { id: "later", label: "Later" }] }] } }, { agentId: t.agentId, runId: sourceRunId });
    months.set(card.id, month);
    return { id: card.id, month };
  }
  async function answer(card: Awaited<ReturnType<typeof ask>>) {
    const { month } = card;
    await issueThreadInteractionService(t.db).answerQuestions({ companyId: t.companyId, id: t.issueId }, card.id, { answers: [{ questionId: "months", optionIds: [month] }] }, { userId: t.owner });
    await worker.deliver(card.id);
    expect(await requests(card.id)).toHaveLength(1);
    return card.id;
  }

  const requests = (id: string) => t.db.select({ id: agentWakeupRequests.id, status: agentWakeupRequests.status,
    error: agentWakeupRequests.error }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, t.companyId),
      eq(agentWakeupRequests.idempotencyKey, `question-response:${id}`)));
  const delivery = (id: string) => t.db.select({ status: issueQuestionResponseDeliveries.status,
    attempts: issueQuestionResponseDeliveries.attemptCount }).from(issueQuestionResponseDeliveries)
    .where(eq(issueQuestionResponseDeliveries.interactionId, id)).then(rows => rows[0]!);

  // Each provider input is JSON containing a bootstrap or resume envelope. Check every entry, not just the first card.
  // A turn that is told to leave the answer to the next one reads it, but doesn't act on it.
  const heard = async (id: string) => (await t.turns()).filter(turn => {
    const text = turn.text!.replaceAll("\\", "");
    const note = text.indexOf(ANSWER_COMES_NEXT);
    if (note >= 0 && text.slice(text.lastIndexOf("Paperclip note", note), note).includes(`"${months.get(id)}"`)) return false;
    for (const [, tail] of text.matchAll(/"humanResponses":\s*(?=(\[.*))/gs)) {
      for (let end = tail!.indexOf("]"); end >= 0; end = tail!.indexOf("]", end + 1)) {
        try {
          const rows = JSON.parse(tail!.slice(0, end + 1));
          if (rows.some((row: { id: string; result: { answers: { optionIds: string[] }[] } }) =>
            row.id === id && row.result.answers[0]?.optionIds.length === 1)) return true;
          break;
        } catch { /* nested array */ }
      }
    }
    return false;
  }).length;

  const cardRuns = async (id: string) => (await t.runs()).filter(run => run.contextSnapshot?.interactionId === id)
    .map(run => ({ status: run.status, errorCode: run.errorCode, scope: run.contextSnapshot?.dependencyBlockedInteraction,
      blockers: run.contextSnapshot?.unresolvedBlockerIssueIds }));
  const scoped = (blocker: string) => ({ status: "succeeded", errorCode: null, scope: true, blockers: [blocker] });

  async function drain() {
    await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId, onError: error => { throw error; } });
    await t.drain();
  }
  async function passes() {
    await drain();
    for (let pass = 0; pass < 2; pass++) {
      await worker.sweepPending();
      await drain();
    }
  }
  async function once(id: string, blocker: string) {
    const evidence = { id, delivery: await delivery(id), wakes: await requests(id), runs: await cardRuns(id), heard: await heard(id) };
    console.info("after sweeps", JSON.stringify(evidence));
    expect(evidence.heard).toBe(1);
    expect(await requests(id)).toHaveLength(1);
    expect((await delivery(id)).status).toMatch(/^(fallback_queued|delivered)$/);
    await stillBlocked(blocker);
  }
  async function stillBlocked(blocker: string) {
    expect((await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!)
      .toMatchObject({ status: "blocked", checkoutRunId: null, executionRunId: null, assigneeAgentId: t.agentId });
    expect((await t.db.select().from(issues).where(eq(issues.id, blocker)))[0]!.status).toBe("in_progress");
  }

  boxIt.each(["alone", "from a delivered source comment", "behind a comment", "worker sweeps only after release"] as const)(
    "paused: %s", async scenario => {
      const behind = scenario === "behind a comment" || scenario === "worker sweeps only after release";
      const { first, blocker } = await blockedTask(scenario === "from a delivered source comment");
      const card = await ask(first.id);
      await setAgent("paused");
      if (behind) await expect(comment("Is March closed?")).rejects.toBeInstanceOf(PersistedExecutionWaitRefusal);
      const id = await answer(card);
      expect((await requests(id))[0]!.status).toBe("deferred_issue_execution");
      if (scenario !== "worker sweeps only after release") await worker.sweepPending();
      await setAgent("active");
      await drain();
      console.info("before sweep", JSON.stringify({ delivery: await delivery(id), wakes: await requests(id), heard: await heard(id) }));
      await passes();
      await once(id, blocker);
      expect(await cardRuns(id)).toEqual([scoped(blocker)]);
    }, 200_000);

  boxIt("both cards are heard once when two answers are waiting together", async () => {
    const { first, blocker } = await blockedTask();
    await setAgent("paused");
    const april = await answer(await ask(first.id));
    const may = await answer(await ask(first.id, "may"));
    await worker.sweepPending();
    await setAgent("active");
    await passes();
    await once(april, blocker);
    await once(may, blocker);
  }, 200_000);

  boxIt.each(["during the turn", "before the turn", "with a queued comment"])("answer after submission: blocked %s", async timing => {
    const { first, blocker } = await blockedTask();
    const card = await ask(first.id);
    if (timing === "during the turn") {
      await t.db.update(issues).set({ status: "done" }).where(eq(issues.id, blocker));
      await setTask("in_progress");
    }
    await t.holdNextTurn();
    await comment("Is March closed?");
    const working = t.drain();
    let id: string;
    try {
      await expect.poll(async () => (await t.turns()).length, { timeout: 60_000, interval: 100 }).toBe(2);
      // Ask the server to keep this reply off the task even on builds that now display promoted replies.
      if (timing === "with a queued comment") await comment("Check the ledger too.", true);
      id = await answer(card);
      await worker.sweepPending();
      expect(await heard(id)).toBe(0);
      expect(await cardRuns(id)).toEqual([]);
      if (timing === "during the turn") {
        await t.db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, blocker));
        await setTask("blocked");
      }
    } finally {
      await t.releaseTurn();
      await working;
    }
    await passes();
    const [, earlier] = await t.runs();
    expect(earlier!.status).toBe("succeeded");
    const submissions = await t.db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.runId, earlier!.id), eq(heartbeatRunEvents.eventType, "turn.submitted")));
    expect(submissions).toHaveLength(1);
    expect(JSON.stringify(submissions).replaceAll("\\", "")).not.toContain('"optionIds":["april"]');
    if (timing === "with a queued comment") {
      const promoted = (await t.runs())[2]!;
      expect(promoted.status).toBe("succeeded");
      expect(await t.db.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.issueId, t.issueId),
        eq(issueComments.createdByRunId, promoted.id), eq(issueComments.authorAgentId, t.agentId), isNull(issueComments.deletedAt)))).toEqual([]);
      expect(promoted.contextSnapshot?.skipIssueComment).toBe(true);
      expect((await t.db.select({ reason: agentWakeupRequests.reason }).from(agentWakeupRequests)
        .where(eq(agentWakeupRequests.id, promoted.wakeupRequestId!)))[0]?.reason).toBe("issue_execution_promoted");
    }
    await once(id, blocker);
    expect(await cardRuns(id)).toEqual([scoped(blocker)]);
  }, 200_000);

  // No pause and no fall: the person writes a message and then answers the card. The message's turn goes first and is told that the
  // answer comes in the next one. So that one has to come.
  boxIt.each([["the turn that asked", "blocked"], ["a later turn", "blocked"], ["the turn that asked", "in_progress"], ["a later turn", "in_progress"]] as const)(
    "a message and then the answer, while %s is at work, on a task that is %s: the answer gets a turn of its own", async (working, status) => {
    vi.stubEnv("PAPERCLIP_AGENT_CHAT_STEERING", "false");
    const { first, blocker } = await blockedTask();
    if (status === "in_progress") {
      await t.db.update(issues).set({ status: "done" }).where(eq(issues.id, blocker));
      await setTask("in_progress");
    }
    const earlier = working === "a later turn" ? await ask(first.id) : null;
    await t.holdNextTurn();
    await comment("Look at the ledger.", true);
    const turn = t.drain();
    let card: Awaited<ReturnType<typeof ask>>;
    try {
      await expect.poll(async () => (await t.turns()).length, { timeout: 60_000, interval: 100 }).toBe(2);
      card = earlier ?? await ask((await t.runs())[1]!.id);
      await comment("Is March closed?", true);
      await answer(card);
    } finally {
      await t.releaseTurn();
      await turn;
    }
    await passes();
    if (status === "blocked") await once(card.id, blocker);
    else expect({ heard: await heard(card.id), requests: (await requests(card.id)).length }).toEqual({ heard: 1, requests: 1 });
    expect(await cardRuns(card.id)).toEqual([status === "blocked" ? scoped(blocker) : { status: "succeeded", errorCode: null, scope: undefined, blockers: undefined }]);
    expect((await t.turns()).filter(one => one.text!.includes(ANSWER_COMES_NEXT))).toHaveLength(1);
  }, 200_000);

  /** The real routes, as the agent in this run or as the signed-in person. */
  const api = (runId?: string) => request(express().use(express.json(), (req, _res, next) => {
    req.actor = (runId ? { type: "agent", source: "agent_jwt", agentId: t.agentId, companyId: t.companyId, runId }
      : { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: false }) as never;
    next();
  }).use("/api", issueRoutes(t.db, {} as never, {}), agentRoutes(t.db)).use(errorHandler));
  const events = async (runId: string) => (await t.db.select({ type: heartbeatRunEvents.eventType }).from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId))).map(event => event.type);
  /** The n-th turn has begun. */
  async function working(n: number) {
    await expect.poll(async () => (await t.turns()).length, { timeout: 90_000, interval: 100 }).toBe(n);
    return (await t.runs()).find(run => run.status === "running")!.id;
  }
  async function stop(runId: string) {
    await expect.poll(() => events(runId), { timeout: 60_000, interval: 100 }).toContain("turn.accepted");
    const pressed = await api().post(`/api/heartbeat-runs/${runId}/cancel`).send({});
    expect(pressed.status, JSON.stringify(pressed.body)).toBe(200);
  }

  /** The turns that say the answer in words: one that a fresh conversation opens with it, or one that brings it with the person's next message. */
  const asNew = async (month: string) => (await t.turns()).filter(one => one.text!.replaceAll("\\", "").includes(`Which month next?: ${month}`)).length;

  // The turn that is told to leave the answer looks at its cards all the same, and replies. That doesn't take the answer up.
  boxIt.each([["ends", "blocked"], ["ends", "in_progress"], ["is stopped", "blocked"], ["is stopped", "in_progress"]] as const)(
    "the turn that leaves the answer lists its cards, replies and %s, on a task that is %s: the answer still comes", async (end, status) => {
    vi.stubEnv("PAPERCLIP_AGENT_CHAT_STEERING", "false");
    const { first, blocker } = await blockedTask();
    if (status === "in_progress") {
      await t.db.update(issues).set({ status: "done" }).where(eq(issues.id, blocker));
      await setTask("in_progress");
    }
    const card = await ask(first.id);
    await t.holdNextTurn();
    await comment("Look at the ledger.", true);
    const turn = t.drain();
    try {
      await working(2);
      await comment("Is March closed?", true);
      await answer(card);
      if (end === "ends") await t.holdNextTurn(); else await t.endlessNextTurn();
      await t.releaseTurn();
      const runId = await working(3);
      expect((await t.turns())[2]!.text).toContain(ANSWER_COMES_NEXT);
      const cards = await api(runId).get(`/api/issues/${t.issueId}/interactions`);
      expect(cards.status, JSON.stringify(cards.body)).toBe(200);
      await expect.poll(() => events(runId), { timeout: 10_000, interval: 50 }).toContain("interaction.response_read");
      await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "agent", authorAgentId: t.agentId, createdByRunId: runId, body: "March is closed." });
      if (end === "is stopped") await stop(runId);
    } finally {
      await t.releaseTurn();
      await turn;
    }
    await passes();
    // A stopped turn's answer waits for the person's next message, and comes in its text.
    if (end === "is stopped") { await comment("Go on, please.", true); await passes(); }
    expect({ brought: end === "ends" ? await heard(card.id) : await asNew("april"), requests: (await requests(card.id)).map(one => one.error) }).toEqual({ brought: 1, requests: [null] });
  }, 300_000);

  // Each answer of a pause has its own turn. The first one's is told that the second comes next. It has still brought the first.
  boxIt("two answers wait in a pause, and the person stops the first one's turn: that answer doesn't come again as a new one", async () => {
    vi.stubEnv("PAPERCLIP_AGENT_CHAT_STEERING", "false");
    const { first } = await blockedTask();
    await setAgent("paused");
    const april = await answer(await ask(first.id)), may = await answer(await ask(first.id, "may"));
    await setAgent("active");
    await t.endlessNextTurn();
    const turn = drain();
    try { await stop(await working(2)); } finally { await turn; }
    await passes();
    expect((await t.turns())[1]!.text).toContain(ANSWER_COMES_NEXT);
    await comment("Go on, please.", true);
    await passes();
    expect({ april: await asNew("april"), may: await asNew("may"), aprilIs: (await delivery(april)).status, mayIs: (await delivery(may)).status })
      .toEqual({ april: 1, may: 1, aprilIs: "delivered", mayIs: "delivered" });
  }, 300_000);

  boxIt("returns the same request once when blocked after queueing", async () => {
    const { first, blocker } = await blockedTask();
    await t.db.update(issues).set({ status: "done" }).where(eq(issues.id, blocker));
    await setTask("in_progress");
    const card = await ask(first.id);
    applyTaskDrain(computeTaskDrain({ ttlMs: null }));
    const id = await answer(card);
    await worker.sweepPending();
    expect((await cardRuns(id)).map(run => run.status)).toEqual(["queued"]);
    await t.db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, blocker));
    await setTask("blocked");
    stopTaskDrain();
    await passes();
    await once(id, blocker);
    expect(await cardRuns(id)).toEqual([{ status: "cancelled", errorCode: "issue_not_in_progress", scope: undefined, blockers: undefined },
      scoped(blocker)]);
    expect((await requests(id))[0]!.status).toBe("completed");
  }, 200_000);

  boxIt.each(["no human resolver", "different agent"])("does not dispatch or loop: %s", async reason => {
    const { first, blocker } = await blockedTask();
    await setAgent("paused");
    const id = await answer(await ask(first.id));
    await worker.sweepPending();
    if (reason === "no human resolver") {
      await t.db.update(issueThreadInteractions).set({ resolvedByUserId: null }).where(eq(issueThreadInteractions.id, id));
    } else {
      const [other] = await t.db.insert(agents).values({ companyId: t.companyId, name: "Other", role: "engineer",
        status: "active", adapterType: "process" }).returning();
      await t.db.update(issueThreadInteractions).set({ createdByAgentId: other!.id }).where(eq(issueThreadInteractions.id, id));
    }
    await setAgent("active");
    await passes();
    expect(await t.turns()).toHaveLength(1);
    expect((await cardRuns(id)).filter(run => run.status !== "cancelled")).toEqual([]);
    expect((await cardRuns(id)).length).toBeLessThanOrEqual(1);
    await stillBlocked(blocker);
  }, 200_000);
});

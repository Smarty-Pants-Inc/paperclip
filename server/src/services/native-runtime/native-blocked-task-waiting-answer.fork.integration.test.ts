// Fork: a person's answer to a card that has to wait before its run can start: behind another run, or while the agent is
// paused. It starts from the line later, on a task that another open task still blocks, and has to be let in then as an
// answer that starts at once is. Real queue, worker, PostgreSQL, executor and Runner. Only the provider is a stand-in.
import { randomUUID } from "node:crypto";
import { and, eq, isNull } from "drizzle-orm";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { agents, agentWakeupRequests, heartbeatRunEvents, issueComments, issueQuestionResponseDeliveries, issueRelations, issues, issueThreadInteractions } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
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
  async function record(card: Awaited<ReturnType<typeof ask>>) {
    const { month } = card;
    await issueThreadInteractionService(t.db).answerQuestions({ companyId: t.companyId, id: t.issueId }, card.id, { answers: [{ questionId: "months", optionIds: [month] }] }, { userId: t.owner });
  }
  async function answer(card: Awaited<ReturnType<typeof ask>>) {
    await record(card);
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

  // The server fell between saving the answer and asking for its delivery. By the time a worker takes it up, the turn of an
  // earlier comment has read the answer from the task.
  boxIt.each(["at once", "while the agent is paused again", "after one more turn", "after one more turn, while the agent is paused again", "on two servers together",
    "a comment's turn asked", "a comment's turn asked, while the agent is paused again", "a comment's turn asked, after one more turn, while the agent is paused again"] as const)(
    "asks for no second turn when one had read the answer before the worker came: %s", async scenario => {
      const { first, blocker } = await blockedTask(scenario.startsWith("a comment's turn asked"));
      const card = await ask(first.id);
      await setAgent("paused");
      await expect(comment("Is March closed?", true)).rejects.toBeInstanceOf(PersistedExecutionWaitRefusal);
      await record(card);
      expect(await requests(card.id)).toEqual([]);
      await setAgent("active");
      await drain();
      expect({ heard: await heard(card.id), requests: await requests(card.id), delivery: await delivery(card.id) })
        .toEqual({ heard: 1, requests: [], delivery: { status: "pending", attempts: 0 } });
      if (scenario.includes("after one more turn")) { await comment("And February?", true); await drain(); }
      const before = (await t.runs()).length, told = await heard(card.id);
      if (scenario === "on two servers together") {
        const peer = questionResponseDeliveryService(t.db, { heartbeat: t.heartbeat });
        await Promise.all([worker.sweepPending(), peer.sweepPending()]);
      }
      if (scenario.endsWith("while the agent is paused again")) {
        await setAgent("paused");
        await worker.sweepPending();
        await setAgent("active");
      }
      await passes();
      console.info("late first claim", JSON.stringify({ delivery: await delivery(card.id), wakes: await requests(card.id), heard: await heard(card.id) }));
      expect(await heard(card.id)).toBe(told);
      expect(await t.runs()).toHaveLength(before);
      expect(await requests(card.id)).toEqual([expect.objectContaining({ status: "coalesced", error: null })]);
      expect((await delivery(card.id)).status).toMatch(/^(fallback_queued|delivered)$/);
      await stillBlocked(blocker);
    }, 200_000);

  // The request then carries that comment too, so it may not be settled. Hearing the answer again is the smaller harm.
  boxIt("still asks for a turn when the card's own comment has reached no turn", async () => {
    const { first, blocker } = await blockedTask();
    const card = await ask(first.id);
    await setAgent("paused");
    await expect(comment("Is March closed?", true)).rejects.toBeInstanceOf(PersistedExecutionWaitRefusal);
    await record(card);
    await setAgent("active");
    await drain();
    expect(await heard(card.id)).toBe(1);
    const [row] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: t.owner,
      body: "Take the smaller ledger first." }).returning();
    await t.db.update(issueThreadInteractions).set({ sourceCommentId: row!.id }).where(eq(issueThreadInteractions.id, card.id));
    await passes();
    expect(await cardRuns(card.id)).toEqual([scoped(blocker)]);
    expect((await t.turns()).filter(turn => turn.text!.includes("Take the smaller ledger first."))).toHaveLength(1);
    await stillBlocked(blocker);
  }, 200_000);

  // No pause and no fall: the person writes a message and then answers the card. The message's turn goes first and is told that the
  // answer comes in the next one. So that one has to come.
  boxIt.each(["the turn that asked", "a later turn"] as const)("a message and then the answer, while %s is at work: the answer gets a turn of its own", async working => {
    vi.stubEnv("PAPERCLIP_AGENT_CHAT_STEERING", "false");
    const { first, blocker } = await blockedTask();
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
    await once(card.id, blocker);
    expect(await cardRuns(card.id)).toEqual([scoped(blocker)]);
    expect((await t.turns()).filter(one => one.text!.includes(ANSWER_COMES_NEXT))).toHaveLength(1);
  }, 200_000);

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

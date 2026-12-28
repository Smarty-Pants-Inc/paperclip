// Fork: a person's answer to a card that has to wait before its run can start: behind another run, or while the agent is
// paused. It starts from the line later, on a task that another open task still blocks, and has to be let in then as an
// answer that starts at once is. Real queue, worker, PostgreSQL, executor and Runner. Only the provider is a stand-in.
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { agents, agentWakeupRequests, issueComments, issueRelations, issues, issueThreadInteractions } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { PersistedExecutionWaitRefusal } from "../deferred-execution-wait.js";
import { applyTaskDrain, computeTaskDrain, stopTaskDrain } from "../task-admission.js";

describeEmbeddedPostgres("a card answered on a blocked task, when the answer has to wait for its run", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  beforeEach(async () => { if (boxSupported) t = await refusingSandboxTask(fixture); });
  afterEach(async () => { stopTaskDrain(); await t?.close(); });

  const setTask = (status: "in_progress" | "blocked") => t.db.update(issues).set({ status, completedAt: null }).where(eq(issues.id, t.issueId));
  const setAgent = (status: "active" | "paused") => t.db.update(agents).set({ status }).where(eq(agents.id, t.agentId));
  /** The first turn is over. Then another open task blocks this one. */
  async function blockedTask() {
    await t.say("Check March.");
    const [first] = await t.drain();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    const blocker = randomUUID();
    await t.db.insert(issues).values({ id: blocker, companyId: t.companyId, title: "Close March", status: "in_progress", responsibleUserId: t.owner });
    await t.db.insert(issueRelations).values({ companyId: t.companyId, issueId: blocker, relatedIssueId: t.issueId, type: "blocks" });
    await setTask("blocked");
    return { first: first!, blocker };
  }
  const comment = async (body: string) => {
    const [row] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: t.owner, body }).returning();
    return t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: t.owner, payload: { issueId: t.issueId, commentId: row!.id, mutation: "comment" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: row!.id, source: "issue.comment", wakeReason: "issue_commented" } });
  };
  /** The agent's own question, answered by a person, with the wake that the answer's delivery sends. */
  async function answer(sourceRunId: string) {
    const [card] = await t.db.insert(issueThreadInteractions).values({ companyId: t.companyId, issueId: t.issueId, kind: "ask_user_questions",
      status: "answered", continuationPolicy: "wake_assignee", createdByAgentId: t.agentId, sourceRunId,
      payload: { version: 1, questions: [{ id: "months", prompt: "Which month next?", selectionMode: "single", options: [{ id: "april", label: "April" }] }] },
      result: { version: 1, answers: [{ questionId: "months", optionIds: ["april"] }] },
      resolvedByUserId: t.owner, resolvedAt: new Date() }).returning();
    const fields = { issueId: t.issueId, interactionId: card!.id, interactionKind: card!.kind, interactionStatus: card!.status,
      sourceCommentId: null, sourceRunId, mutation: "interaction" };
    const wake = t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: t.owner, idempotencyKey: `question-response:${card!.id}`, payload: fields,
      contextSnapshot: { ...fields, taskId: t.issueId, wakeReason: "issue_commented", source: "issue.interaction.respond" } });
    return { card: card!, wake };
  }
  /** The server's own passes, as its timer makes them. More than one, so that a second delivery would show. */
  async function passes() {
    for (let pass = 0; pass < 3; pass++) {
      await t.heartbeat.resumeDeferredExecutionReceipts({ onError: error => { throw error; } });
      await t.drain();
    }
  }
  /** The turns that give the model this card as a person's own answer. */
  const answered = async (cardId: string) => (await t.turns()).filter(turn => new RegExp(`humanResponses[\\\\"]+:\\[\\{[\\\\"]+id[\\\\"]+:[\\\\"]+${cardId}`).test(turn.text!)).length;
  const cardRuns = async (cardId: string) => (await t.runs()).filter(run => run.contextSnapshot?.interactionId === cardId)
    .map(run => ({ status: run.status, errorCode: run.errorCode, scope: run.contextSnapshot?.dependencyBlockedInteraction, blockers: run.contextSnapshot?.unresolvedBlockerIssueIds }));
  const stillBlocked = async () => expect((await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!)
    .toMatchObject({ status: "blocked", checkoutRunId: null, executionRunId: null });

  boxIt.each([["alone", false], ["behind a comment's run", true]] as const)("reaches the model once after the agent was paused: %s", async (_how, behindComment) => {
    const { first, blocker } = await blockedTask();
    await setAgent("paused");
    if (behindComment) await expect(comment("Is March closed?")).rejects.toBeInstanceOf(PersistedExecutionWaitRefusal);
    const { card, wake } = await answer(first.id);
    await expect(wake).rejects.toBeInstanceOf(PersistedExecutionWaitRefusal);
    await setAgent("active");
    await passes();
    // The comment's turn opens with everything a person has said since, this answer too. Then the answer needs no turn of its own.
    expect(await cardRuns(card.id)).toEqual(behindComment ? [] : [{ status: "succeeded", errorCode: null, scope: true, blockers: [blocker] }]);
    expect(await answered(card.id), "the person's answer in the turns of the model").toBe(1);
    await stillBlocked();
  }, 200_000);

  boxIt("reaches the model once after a turn that was at work when it came, and in which the task was blocked", async () => {
    const { first, blocker } = await blockedTask();
    await t.db.update(issues).set({ status: "done" }).where(eq(issues.id, blocker));
    await setTask("in_progress");
    await t.hold("answer");
    await comment("Is March closed?");
    const working = t.drain();
    await expect.poll(async () => (await t.turns()).length, { timeout: 60_000, interval: 100 }).toBe(2);
    const { card, wake } = await answer(first.id);
    await wake;
    expect(await cardRuns(card.id), "it waits behind the turn").toEqual([]);
    await t.db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, blocker));
    await setTask("blocked");
    await t.release("answer");
    await working;
    await passes();
    expect(await cardRuns(card.id)).toEqual([{ status: "succeeded", errorCode: null, scope: true, blockers: [blocker] }]);
    expect(await answered(card.id), "the person's answer in the turns of the model").toBe(1);
    await stillBlocked();
  }, 200_000);

  boxIt("goes back in line when the task is blocked after its run was queued, and then reaches the model once", async () => {
    const { first, blocker } = await blockedTask();
    // Nothing blocks the task when the answer comes, and its run is queued like any other. The server is about to restart
    // and starts nothing. Meanwhile the task gets its blocker.
    await t.db.update(issues).set({ status: "done" }).where(eq(issues.id, blocker));
    await setTask("in_progress");
    applyTaskDrain(computeTaskDrain({ ttlMs: null }));
    const { card, wake } = await answer(first.id);
    await wake;
    expect((await cardRuns(card.id)).map(run => run.status)).toEqual(["queued"]);
    await t.db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, blocker));
    await setTask("blocked");
    stopTaskDrain();
    await passes();
    expect(await cardRuns(card.id)).toEqual([{ status: "cancelled", errorCode: "issue_not_in_progress", scope: undefined, blockers: undefined },
      { status: "succeeded", errorCode: null, scope: true, blockers: [blocker] }]);
    expect(await answered(card.id), "the person's answer in the turns of the model").toBe(1);
    expect(await t.db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, t.companyId),
      eq(agentWakeupRequests.idempotencyKey, `question-response:${card.id}`))), "one request, used up").toEqual([{ status: "completed" }]);
    await stillBlocked();
  }, 200_000);

  boxIt("starts nothing when no person's answer stands any more, and doesn't try again at each pass", async () => {
    const { first } = await blockedTask();
    await setAgent("paused");
    const { card, wake } = await answer(first.id);
    await expect(wake).rejects.toBeInstanceOf(PersistedExecutionWaitRefusal);
    await t.db.update(issueThreadInteractions).set({ resolvedByUserId: null }).where(eq(issueThreadInteractions.id, card.id));
    await setAgent("active");
    await passes();
    expect((await cardRuns(card.id)).filter(run => run.status !== "cancelled"), "no turn without a person's answer").toEqual([]);
    expect((await cardRuns(card.id)).length, "and no new try at each pass").toBeLessThanOrEqual(1);
    expect(await answered(card.id)).toBe(0);
    await stillBlocked();
  }, 200_000);
});

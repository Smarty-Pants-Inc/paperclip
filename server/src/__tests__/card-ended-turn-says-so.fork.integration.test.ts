// Fork: the server records when a card cuts a turn short without changing the stored wait. The agent's next turns are told
// in their opening, long or short, until an uninterrupted successful turn with the outcome.
// Real PostgreSQL, heartbeat service, executor, card routes, answer service and run end; only the provider session is a stand-in (see the helper).
// What the person does goes through the heartbeat service that knows the stand-in: a route has one of its own, whose run would need a real provider.
import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { agents, authUsers, companyMemberships, heartbeatRuns, issueComments, issueQuestionResponseDeliveries, issues, issueThreadInteractions } from "@paperclipai/db";
import type { PrpStructuredRunResult } from "../vendor/paperclip-runner/index.js";
import { withdrawIssueThreadInteractionAndNotify } from "../routes/issues.js";
import { logActivity } from "../services/activity-log.js";
import { configureAgentLifecycle } from "../services/agent-lifecycle.js";
import { createLifecycleDriver } from "../services/agent-lifecycle-driver.js";
import { contextCompactionService } from "../services/context-compaction.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { registerNativeCancellationDelivery } from "../services/native-runtime/native-cancellation-delivery.js";
import { createPluginWorkerManager } from "../services/plugin-worker-manager.js";
import { currentControllerBootId } from "../services/controller-process-identity.js";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import { deliverOwnedPersonStops } from "../services/native-runtime/native-person-stop-delivery.js";
import { chatCardTurns, type Turn } from "./helpers/chat-card-turns.fork.js";
import { describeEmbeddedPostgres, waitForCondition } from "./helpers/native-restart.js";

const TITLE = "Dig the north bed?", ORDER = "Ask me whether you may dig the north bed, then tell the gardener.", PERSON = "chat-person";
const WARNING = "Paperclip ended this turn because a card waits for an answer. Later steps may not have been done; check them before going on.";
const TOLD = "Paperclip ended your turn as soon as you had put up a card";

describeEmbeddedPostgres("a turn that the server ended at a card", () => {
  const t = chatCardTurns();
  type Task = Awaited<ReturnType<typeof t.chat>>;
  const storedReport = async (runId: string) => {
    const [run] = await t.db().select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    return run!.result!.nativeResult as PrpStructuredRunResult;
  };
  const checkCutoff = async (runId: string, cardId?: string) => {
    const { body } = await t.person().get(`/api/heartbeat-runs/${runId}/events?limit=1000`).expect(200);
    const events = body.filter((event: { eventType: string }) => event.eventType === "interaction.ended_turn");
    expect(events).toMatchObject(cardId ? [{ message: WARNING, payload: { interactionId: cardId } }] : []);
  };
  /** What the run's page shows of its report: the line at the top, and the work that is left. */
  const report = async (runId: string) => {
    const native = await storedReport(runId);
    return { summary: native.summary, left: native.completionClaim.remainingWork.map(work => work.description) };
  };
  const turn = async (f: Task, number: number) => {
    await waitForCondition(`turn ${number}`, async () => t.turns().length >= number, 40_000).catch(async error => { throw new Error(`${(error as Error).message}: ${await f.dump()}`); });
    await f.ended();
  };
  /** What each turn is told in its opening. */
  const told = () => t.turns().map(({ opening }) => opening.includes(TOLD) ? "note" : "nothing");
  const taskAndCard = async (f: Task) => {
    const [task] = await t.db().select().from(issues).where(eq(issues.id, f.issueId));
    const [card] = await t.db().select().from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, f.issueId));
    return { task: task!, card: card! };
  };
  /** What the person presses on the card, as the card's routes do it. */
  const press = {
    accept: async (f: Task) => {
      const { task, card } = await taskAndCard(f), cardOf = { issueId: f.issueId, interactionId: card.id, interactionKind: card.kind, interactionStatus: "accepted", sourceRunId: card.sourceRunId };
      await issueThreadInteractionService(t.db()).acceptInteraction(task, card.id, {}, { userId: PERSON });
      await t.heartbeat().wakeup(f.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: PERSON,
        idempotencyKey: `interaction:${card.id}:accepted`, payload: { ...cardOf, mutation: "interaction" },
        contextSnapshot: { ...cardOf, taskId: f.issueId, wakeReason: "issue_commented", source: "issue.interaction.accept" } });
    },
    withdraw: async (f: Task) => {
      const { task, card } = await taskAndCard(f);
      await withdrawIssueThreadInteractionAndNotify({ db: t.db(), heartbeat: t.heartbeat(), issue: task, interactionId: card.id, body: { reason: "No need." },
        actor: { actorType: "user", actorId: PERSON, sessionId: null, agentId: null, runId: null, agentApiKeyId: null, actorSource: "local_implicit" } });
    },
    /** The card stays open, but nobody waits for it any more. That starts no turn. */
    setAside: async (f: Task) => {
      await issueThreadInteractionService(t.db()).dismissInteraction({ id: f.issueId, companyId: f.companyId }, (await taskAndCard(f)).card.id, { userId: PERSON });
      await f.send("Go on without it.");
    },
  };
  /** The agent hands in a report of its own, in which it waits for the person's next words. A short opening doesn't repeat the task's contract. */
  const rests = async (turn: Turn, summary: string, left: string[] = []) => {
    const contract = t.turns().filter(({ opening }) => opening).map(({ opening }) => (JSON.parse(opening) as { completionContract?: { revision: string; criteria: Array<{ id: string }> } }).completionContract).findLast(Boolean)!;
    await turn.record("run.result.proposed", { schema: "paperclip.run_result.v1", reportedWorkDisposition: "yielded", summary, completionClaim: { contractRevision: contract.revision, objectiveSatisfied: false,
      criteria: contract.criteria.map(({ id }) => ({ criterionId: id, status: "unknown", evidenceRefs: [] })), remainingWork: left.map(description => ({ description, blocksCompletion: false })) }, evidence: [], verification: [],
      attentionRequests: [], artifacts: [], continuation: { kind: "response_wake", summary: "Go on when the person writes.", idempotencyKey: `rests:${turn.runId}` } });
  };
  /** As the Runner records what it hands to the model, and that the model has it. Only then can the next opening be short. */
  const taken = async (turn: Turn) => { await turn.record("turn.submitted", { text: turn.opening }); await turn.record("turn.accepted", { turnId: turn.runId }); };
  /** The agent asks for permission and is cut off. `later` are its turns after that, from the second on; a turn without one of its own does what is left. */
  const cutOff = async (later: Array<(f: Task, turn: Turn) => Promise<void>>, first = async (_turn: Turn) => undefined as void) => {
    const f = await t.chat(false);
    t.play(async turn => {
      if (turn.number === 1) { await first(turn); await turn.card("confirmation", TITLE); }
      else await (later[turn.number - 2] ?? (async (_f, turn) => rests(turn, "The gardener knows.")))(f, turn);
    });
    await f.send(ORDER);
    await f.ended();
    return f;
  };
  const answersSomethingElse = async (_f: Task, turn: Turn) => { await turn.final("Two spades deep."); await rests(turn, "I wait for your yes."); };

  it("the turn after the decision falls: the one that takes over is told as well, and after a turn that ended well nobody is told any more", async () => {
    const f = await cutOff([async () => { throw new Error("the provider went away"); }]);
    await press.accept(f);
    await turn(f, 2);
    await f.send("Please go on.");
    await turn(f, 3);
    await f.send("One more thing.");
    await turn(f, 4);
    expect(told(), await f.dump()).toEqual(["nothing", "note", "note", "nothing"]);
  }, 180_000);

  it.each([
    ["accepts the card after it", "after", "accept"], ["accepts the card while it works", "during", "accept"],
    ["withdraws the card after it", "after", "withdraw"], ["withdraws the card while it works", "during", "withdraw"],
    ["sets the card aside after it", "after", "setAside"],
  ] as const)("the turn for something else ends well, and the person %s: the turn that is given this is told as well", async (_what, when, how) => {
    const f = await cutOff([async (f, turn) => { if (when === "during") await press[how](f); await answersSomethingElse(f, turn); }]);
    await f.send("How deep?");
    await turn(f, 2);
    if (when === "after") await press[how](f);
    await turn(f, 3);
    await f.send("One more thing.");
    await turn(f, 4);
    expect(told(), await f.dump()).toEqual(["nothing", "note", "note", "nothing"]);
  }, 180_000);

  it("in a conversation that is kept, the next turn gets only what is new: that short opening tells it as well", async () => {
    const also = (then: (f: Task, turn: Turn) => Promise<void>) => async (f: Task, turn: Turn) => { await taken(turn); await then(f, turn); };
    const f = await cutOff([also(answersSomethingElse), also(answersSomethingElse), also(answersSomethingElse)], taken);
    for (const [words, number] of [["How deep?", 2], ["And how wide?", 3]] as const) { await f.send(words); await turn(f, number); }
    await press.accept(f);
    await turn(f, 4);
    await f.send("One more thing.");
    await turn(f, 5);
    const short = t.turns().map(({ opening }) => !("completionContract" in (JSON.parse(opening) as object)));
    expect({ told: told(), short: short[2] }, await f.dump()).toEqual({ told: ["nothing", "note", "note", "note", "nothing"], short: true });
  }, 180_000);

  it("an unrelated message while permission is pending asks for independent steps now, and dependent steps only with permission", async () => {
    const f = await cutOff([answersSomethingElse]);
    await f.send("How deep?");
    await turn(f, 2);
    expect((await taskAndCard(f)).card.status).toBe("pending");
    const opening = t.turns()[1]!.opening;
    expect(opening).toContain(TITLE);
    expect(opening).toContain("Do those that don't depend on the card; do the others only once you have an answer that allows them.");
  }, 120_000);

  // A timed-out question becomes a card. Stop holds its answer, then a colleague's turn ends well without it.
  const heldAnswer = async (failOnAnswer = false, onReservation?: (task: Task) => Promise<void>) => {
    const working = Promise.withResolvers<void>();
    const f: Task = await t.chat(false, async runId => {
      if (onReservation && t.turns().length === 3) {
        expect(await delivery()).toMatchObject({ status: "reserved", targetRunId: runId });
        await onReservation(f);
      }
    });
    await t.db().update(agents).set({ adapterConfig: { provider: "pi_rpc", model: "paperclip/gpt-6.1-sol", lifecycleMode: "warm", idleTimeoutMs: 60_000 } }).where(eq(agents.id, f.agentId));
    t.play(async turn => {
      if (turn.number === 1) {
        // A question of the model's own program runs out of its live time. The server takes it over as a card and ends the turn at it.
        const requestId = "colour", itemId = `${turn.runId}:colour`;
        await turn.record("runtime_request.expired", { reason: "durable_handoff", replayAllowed: false, requestKind: "runtime", requestType: "input", requestId, adapter: "stand-in",
          request: { schema: "paperclip.runtime_request.v2", requestKind: "runtime", requestId, type: "input", status: "pending", turnId: turn.runId, itemId, input: { schema: "paperclip.question_set.v1", title: "Which colour?",
            questions: [{ id: "q1", prompt: "Which colour?", required: true, answerMode: "single_select", options: [{ id: "red", label: "Red" }, { id: "blue", label: "Blue" }] }] } } });
        await turn.tool("tell-the-gardener");
        return;
      }
      if (turn.number === 2) { working.resolve(); await turn.read(); return; }
      await taken(turn);
      if (failOnAnswer && turn.opening.includes("Which colour?: Blue")) throw new Error("provider lost after accepting the answer");
      await turn.final("Yes.");
      await rests(turn, "I wait.");
    });
    await f.send("Ask me for the colour, then tell the gardener.");
    await f.ended();
    await f.send("Which colours are there?");
    await working.promise;
    const { card } = await taskAndCard(f);
    await f.answer(card.id);
    // The person stops the running turn at the page. The server that holds the turn hands the Stop to it, as its delivery worker does.
    const { status, body } = await t.person().post(`/api/heartbeat-runs/${t.turns()[1]!.runId}/cancel`).send({});
    expect(status, JSON.stringify(body)).toBeLessThan(300);
    await deliverOwnedPersonStops(t.db(), [t.turns()[1]!.runId], currentControllerBootId(), new AbortController().signal);
    await f.ended();
    // Somebody else writes. Their turn sees only that there is an answer.
    await t.db().insert(authUsers).values({ id: "colleague", name: "Sam Example", email: "sam@example.test", createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    await t.db().insert(companyMemberships).values({ companyId: f.companyId, principalType: "user", principalId: "colleague", membershipRole: "owner", status: "active" }).onConflictDoNothing();
    const [message] = await t.db().insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "user", authorUserId: "colleague", body: "How is it going?" }).returning();
    await t.heartbeat().wakeup(f.agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: "colleague",
      payload: { issueId: f.issueId, commentId: message!.id }, contextSnapshot: { issueId: f.issueId, taskId: f.issueId, taskKey: f.issueId, source: "issue.comment", wakeReason: "issue_commented",
        commentId: message!.id, wakeCommentId: message!.id } });
    await turn(f, 3);
    const delivery = async () => (await t.db().select().from(issueQuestionResponseDeliveries)
      .where(eq(issueQuestionResponseDeliveries.interactionId, card.id)))[0]!;
    return { f, delivery };
  };
  const bringsAnswer = () => t.turns().map(({ opening }) => opening.includes("Which colour?: Blue"));
  const runAt = async (number: number) => (await t.db().select().from(heartbeatRuns)
    .where(eq(heartbeatRuns.id, t.turns()[number - 1]!.runId)))[0]!;

  it("a person's Stop holds their answer back and somebody else's turn ends well meanwhile: both that turn and the one bringing the answer are told", async () => {
    const { f } = await heldAnswer();
    await f.send("Go on, please.");
    await turn(f, 4);
    await f.send("One more thing.");
    await turn(f, 5);
    expect({ brings: bringsAnswer(), told: told() }, await f.dump()).toEqual({ brings: [false, false, false, true, false], told: ["nothing", "note", "note", "note", "nothing"] });
  }, 180_000);

  it("blocking at provider startup takes the reservation back: neither opening guesses the outcome", async () => {
    const { f, delivery } = await heldAnswer(false, async f => {
      await t.person().patch(`/api/issues/${f.issueId}`).send({
        status: "blocked", unblockDescriptor: { owner: "board", action: "Wait for the weather." },
      }).expect(200);
    });
    await f.send("Go on, please.");
    await turn(f, 4);
    expect((await delivery()).status).toBe("held");
    expect(t.turns()[3]!.opening).not.toContain("Blue");
    await t.person().patch(`/api/issues/${f.issueId}`).send({ status: "in_progress" }).expect(200);
    await f.ended();
    await f.send("Now go on.");
    await turn(f, 5);
    expect(await delivery()).toMatchObject({ status: "delivered", targetRunId: t.turns()[4]!.runId });
    expect((await runAt(5)).status).toBe("succeeded");
    await f.send("One more thing.");
    await turn(f, 6);
    expect(bringsAnswer()).toEqual([false, false, false, false, true, false]);
    expect(told()).toEqual(["nothing", "note", "note", "note", "note", "nothing"]);
    for (const { opening } of t.turns().slice(3, 5)) {
      expect(opening).toContain("Which colour?");
      expect(opening).not.toMatch(/This is (still open|over):/);
    }
  }, 180_000);

  it.each(["succeeds", "fails"])("a successful turn without its reserved answer cannot clear the note when the delivery turn %s", async outcome => {
    const { f, delivery } = await heldAnswer(outcome === "fails", async f => {
      // Isolate the decision read by returnOvertaken from the board PATCH's loss of the execution lease.
      await logActivity(t.db(), { companyId: f.companyId, actorType: "user", actorId: PERSON, action: "issue.updated",
        entityType: "issue", entityId: f.issueId, details: { status: "blocked" } });
    });
    await f.send("Go on, please.");
    await turn(f, 4);
    expect((await runAt(4)).status).toBe("succeeded");
    expect((await delivery()).status).toBe("held");
    await f.send("Now go on.");
    await turn(f, 5);
    expect(await delivery()).toMatchObject({ status: "delivered", targetRunId: t.turns()[4]!.runId });
    expect((await runAt(5)).status).toBe(outcome === "fails" ? "failed" : "succeeded");
    expect(bringsAnswer()).toEqual([false, false, false, false, true]);
    await f.send("Continue.");
    await turn(f, 6);
    expect((await runAt(6)).status).toBe("succeeded");
    await f.send("One more thing.");
    await turn(f, 7);
    expect(told()).toEqual(["nothing", "note", "note", "note", "note", outcome === "fails" ? "note" : "nothing", "nothing"]);
  }, 180_000);

  it("a failed turn that received the answer leaves the note for the next successful turn", async () => {
    const { f, delivery } = await heldAnswer(true);
    await f.send("Go on, please.");
    await turn(f, 4);
    expect(await delivery()).toMatchObject({ status: "delivered", targetRunId: t.turns()[3]!.runId });
    expect((await runAt(4)).status).toBe("failed");
    await f.send("Continue.");
    await turn(f, 5);
    expect((await runAt(5)).status).toBe("succeeded");
    await f.send("One more thing.");
    await turn(f, 6);
    expect(bringsAnswer()).toEqual([false, false, false, true, false, false]);
    expect(told()).toEqual(["nothing", "note", "note", "note", "note", "nothing"]);
  }, 180_000);

  it("copying the warning without a card produces neither an event nor a reminder", async () => {
    const f = await t.chat(false);
    t.play(async turn => rests(turn, "I looked at an old report.", [WARNING]));
    await f.send(`What does this line mean: ${WARNING}`);
    await f.ended();
    await checkCutoff(t.turns()[0]!.runId);
    await f.send("Thank you.");
    await turn(f, 2);
    expect(told(), await f.dump()).toEqual(["nothing", "nothing"]);
  }, 120_000);

  it("a session with a goal goes on past its card and ends by itself: neither the report nor the next turn says that Paperclip ended it", async () => {
    const f = await t.chat(false);
    const goal = (turn: Turn, status: "active" | "complete") => turn.record("session.goal.updated", { goal: { objective: "Plan the garden", status, tokenBudget: null, tokensUsed: 1, elapsedSeconds: 1, iterations: 0,
      lastReason: null, createdAt: new Date().toISOString(), updatedAt: new Date().toISOString(), completedAt: null, workingNow: false } });
    t.play(async turn => {
      if (turn.number > 1) { await rests(turn, "The bed is dug."); return; }
      await goal(turn, "active");
      await turn.card("confirmation", TITLE);
      await turn.tool("tell-the-gardener");
      await goal(turn, "complete");
      await turn.final("The gardener knows.");
    });
    await f.send(ORDER);
    await f.ended();
    const [first] = t.turns();
    await checkCutoff(first!.runId);
    expect({ later: first!.steps.slice(1), cancelled: first!.cancelled, ...await report(first!.runId) }, await f.dump()).toEqual({
      later: ["tell-the-gardener"], cancelled: false, summary: `Waiting for ${TITLE}.`, left: ["Resume after the durable interaction is resolved."] });
    await press.accept(f);
    await turn(f, 2);
    expect(told(), await f.dump()).toEqual(["nothing", "nothing"]);
  }, 120_000);

  it.each([["a task", false], ["a chat", true]] as const)("in %s, a card that asks for permission still ends the turn at once, and the event and the next turn say so", async (_where, conversation) => {
    const f = await t.chat(conversation);
    let after = false;
    t.play(async turn => {
      if (turn.number > 1) { await turn.final("Two spades deep."); if (!conversation) await rests(turn, "I wait for your yes."); return; }
      await turn.card("confirmation", TITLE); after = true; await turn.final("I have dug.");
    });
    await f.send("Dig the north bed once I say yes.");
    await f.ended();
    const first = t.turns()[0]!;
    await checkCutoff(first.runId, (await taskAndCard(f)).card.id);
    expect({ after, cancelled: t.turns().map(turn => turn.cancelled), cards: await f.cards(), ...await report(first.runId) }, await f.dump()).toEqual({
      after: false, cancelled: [true], cards: [{ kind: "request_confirmation", status: "pending" }], summary: `Waiting for ${TITLE}.`, left: ["Resume after the durable interaction is resolved."] });
    await f.send("How deep?");
    await turn(f, 2);
    expect(told()[1], await f.dump()).toBe("note");
  }, 120_000);

  it("a partial verdict leaves the card open; only the last decision ends it", async () => {
    const f = await t.chat(false);
    t.play(async turn => {
      if (turn.number === 1) {
        await turn.card("item_verdicts", "Decide both beds?", { items: [{ id: "north", label: "North" }, { id: "south", label: "South" }] });
      } else if (turn.number === 2) await turn.final("I read the first decision.");
      else await rests(turn, "Both beds decided.");
    });
    await f.send(ORDER);
    await f.settled();
    const { card } = await taskAndCard(f);
    // As the verdict route does, with one wake per distinct decision window.
    const approve = async (id: string, window: number) => {
      const { task } = await taskAndCard(f);
      const { interaction, newlyResolvedItemIds } = await issueThreadInteractionService(t.db()).submitItemVerdicts(
        task, card.id, { verdicts: [{ id, verdict: "approve" }] }, { userId: PERSON });
      const decision = { issueId: f.issueId, interactionId: card.id, interactionKind: card.kind, interactionStatus: interaction.status,
        sourceRunId: card.sourceRunId, newlyResolvedItemIds, itemVerdicts: { newlyResolvedItemIds, coalesceWindowMs: 2_000 } };
      await t.heartbeat().wakeup(f.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: PERSON, allowRunCoalescing: true,
        idempotencyKey: `request_item_verdicts:${f.issueId}:${card.id}:${window}`, payload: { ...decision, mutation: "interaction" },
        contextSnapshot: { ...decision, taskId: f.issueId, wakeReason: "issue_commented", source: "issue.interaction.verdicts" } });
    };
    await approve("north", 1);
    await turn(f, 2);
    expect(JSON.parse(t.turns()[1]!.opening).interactionResponses).toMatchObject([
      { interactionId: card.id, response: { status: "pending", result: { complete: false } } },
    ]);
    await approve("south", 2);
    await turn(f, 3);
    expect(JSON.parse(t.turns()[2]!.opening).interactionResponses).toMatchObject([
      { interactionId: card.id, response: { status: "answered", result: { complete: true } } },
    ]);
    await f.send("Anything else?");
    await turn(f, 4);
    await f.settled();
    expect(told()).toEqual(["nothing", "note", "note", "nothing"]);
  }, 120_000);

  it("Compact now submits no opening and leaves the dismissal note for the next message", async () => {
    const f = await cutOff([async () => {}], taken);
    const { card } = await taskAndCard(f);
    await issueThreadInteractionService(t.db()).dismissInteraction({ id: f.issueId, companyId: f.companyId }, card.id, { userId: PERSON });
    const { runId } = await contextCompactionService(t.db(), { wakeup: t.heartbeat().wakeup }).request({
      companyId: f.companyId, issue: (await taskAndCard(f)).task, userId: PERSON,
    });
    await turn(f, 2);
    expect(t.turns()[1]).toMatchObject({ runId, opening: "" });
    const [control] = await t.db().select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    await f.send("Go on without it.");
    await turn(f, 3);
    await f.send("Anything else?");
    await turn(f, 4);
    await f.settled();
    expect({ marked: control!.contextSnapshot?.cardEndedTurnTold, told: told() }).toEqual({
      marked: [], told: ["nothing", "nothing", "note", "nothing"],
    });
  }, 120_000);

  it.each(["Stop", "Pause"] as const)("%s interrupts the decision turn even when Pi reports success; the next turn still gets the note", async action => {
    const f = await t.chat(false), working = Promise.withResolvers<void>();
    await t.db().update(agents).set({ adapterConfig: { provider: "pi_rpc", model: "paperclip/gpt-6.1-sol", lifecycleMode: "warm", idleTimeoutMs: 60_000 } }).where(eq(agents.id, f.agentId));
    t.play(async turn => {
      await taken(turn);
      if (turn.number === 1) await turn.card("confirmation", TITLE);
      else if (turn.number === 2) { working.resolve(); await turn.read(); }
      else await rests(turn, "The gardener knows.");
    });
    await f.send(ORDER);
    await f.settled();
    await press.accept(f);
    await working.promise;
    const runId = t.turns()[1]!.runId;
    // The owning controller handles routed interruptions, including a Pause sent by a different process.
    const work = createDeliveryWorkCoordinator({ owner: t.db(), canRun: () => true, onError: error => { throw error; } });
    const delivery = registerNativeCancellationDelivery(t.db(), work, { personStopRunCancellation: t.heartbeat() });
    try {
      await delivery.ready;
      if (action === "Stop") {
        const response = await t.person().post(`/api/heartbeat-runs/${runId}/cancel`).send({});
        expect(response.status).toBeLessThan(300);
      } else {
        const response = await t.person().post(`/api/agents/${f.agentId}/pause`).send({});
        expect(response.status).toBeLessThan(300);
      }
      await f.settled();
    } finally {
      await delivery.stop();
      await work.stop();
    }
    const [stopped] = await t.db().select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    expect(stopped!.status).toBe("succeeded");
    expect(stopped!.resultJson?.[action === "Stop" ? "personStop" : "pauseTurnStop"]).toBeTruthy();
    if (action === "Stop") await f.send("Go on.");
    else {
      const plugins = createPluginWorkerManager();
      const worker = configureAgentLifecycle(t.db(), createLifecycleDriver(t.db(), plugins));
      // Let the production onReady queue the restart. Only the fixture heartbeat has the scripted provider.
      closeProcessRunAdmission();
      try {
        await worker.process(f.agentId);
        await t.person().post(`/api/agents/${f.agentId}/resume`).send({}).expect(200);
        await worker.process(f.agentId);
      } finally {
        resetProcessRunAdmissionForTests();
        await worker.stop();
        await plugins.stopAll();
      }
      await t.heartbeat().resumeQueuedRunsForAgent(f.companyId, f.agentId);
    }
    await turn(f, 3);
    if (action === "Pause") expect((await runAt(3)).contextSnapshot?.interruptedRunId).toBe(runId);
    await f.send("Anything else?");
    await turn(f, 4);
    await f.settled();
    expect(told()).toEqual(["nothing", "note", "note", "nothing"]);
  }, 180_000);

  it("the entire stored wait result stays unchanged", async () => {
    const f = await cutOff([]);
    const { card } = await taskAndCard(f);
    const first = t.turns()[0]!;
    const contract = JSON.parse(first.opening).completionContract as { revision: string; criteria: Array<{ id: string }> };
    const ref = `interaction:${card.id}`;
    // The server's governed wait, including the exact summary used by external chats.
    expect(await storedReport(first.runId)).toEqual({
      schema: "paperclip.run_result.v1",
      reportedWorkDisposition: "yielded",
      summary: `Waiting for ${TITLE}.`,
      completionClaim: {
        contractRevision: contract.revision,
        objectiveSatisfied: false,
        criteria: contract.criteria.map(({ id }) => ({ criterionId: id, status: "unknown", evidenceRefs: [ref] })),
        remainingWork: [
          { description: "Resume after the durable interaction is resolved.", blocksCompletion: true },
        ],
      },
      evidence: [{ ref }],
      verification: [],
      attentionRequests: [],
      artifacts: [{ kind: "issue_thread_interaction", ref }],
      continuation: {
        kind: "response_wake",
        summary: "Resume from the resolved interaction response without repeating prior work.",
        idempotencyKey: `interaction-response:${card.id}`,
      },
    });
  }, 120_000);

  const unrelated = "What is the capital of Norway?";
  const checkReset = async (f: Task, boundary: string) => {
    await waitForCondition("the chat to start a new session", async () => {
      const [chat] = await t.db().select().from(issues).where(eq(issues.id, f.issueId));
      return chat?.conversationBoundaryCommentId === boundary && chat.conversationSessionGeneration === 1;
    }, 40_000);
    await f.settled();
  };
  const nextTopic = async (f: Task) => {
    await f.send(unrelated);
    await turn(f, 2);
    expect(t.turns()[1]!.opening).toContain(unrelated);
    expect(told(), await f.dump()).toEqual(["nothing", "nothing"]);
  };

  it.each(["confirmation", "questions"] as const)("after /new, the previous %s card does not send the agent back to the old topic", async kind => {
    const f = await t.chat();
    t.play(async turn => {
      if (turn.number === 1) await turn.card(kind, TITLE);
      await turn.final("Oslo.");
    });
    await f.send(ORDER);
    await f.settled();
    await checkReset(f, await f.send("/new"));
    const question = kind === "questions";
    expect(await f.cards()).toEqual([{ kind: question ? "ask_user_questions" : "request_confirmation", status: question ? "expired" : "pending" }]);
    if (!question) expect(t.turns()[0]!.cancelled).toBe(true);
    // On versions where questions don't end the turn there was no cutoff to report.
    const first = t.turns()[0]!;
    await checkCutoff(first.runId, first.cancelled ? (await taskAndCard(f)).card.id : undefined);
    await nextTopic(f);
  }, 120_000);

  it("a /new message sent while the old turn works precedes its card, but that card still belongs to the old chat", async () => {
    const f = await t.chat();
    let boundary = "";
    t.play(async turn => {
      if (turn.number === 1) {
        boundary = await f.send("/new");
        await turn.card("confirmation", TITLE);
      } else await turn.final("Oslo.");
    });
    await f.send(ORDER);
    await f.ended();
    await checkReset(f, boundary);
    const { card } = await taskAndCard(f);
    expect(card.sourceRunId).toBe(t.turns()[0]!.runId);
    expect(t.turns()[0]!.cancelled).toBe(true);
    await nextTopic(f);
  }, 120_000);

  it("accepting the old card after /new brings the answer but not the cutoff note", async () => {
    const f = await t.chat();
    t.play(async turn => {
      if (turn.number === 1) await turn.card("confirmation", TITLE);
      else await turn.final("Thank you.");
    });
    await f.send(ORDER);
    await f.settled();
    await checkReset(f, await f.send("/new"));
    const { card } = await taskAndCard(f);
    await press.accept(f);
    await turn(f, 2);
    expect(JSON.parse(t.turns()[1]!.opening).interactionResponses).toMatchObject([{ interactionId: card.id, response: { status: "accepted" } }]);
    expect(told(), await f.dump()).toEqual(["nothing", "nothing"]);
  }, 120_000);

  it("a permission card raised in the new chat after /new still gets its note", async () => {
    const f = await t.chat();
    t.play(async turn => {
      if (turn.number === 1) await turn.card("confirmation", TITLE);
      else await turn.final("Two spades deep.");
    });
    await checkReset(f, await f.send("/new"));
    await f.send(ORDER);
    await f.settled();
    await f.send("How deep?");
    await turn(f, 2);
    expect(told(), await f.dump()).toEqual(["nothing", "note"]);
    expect(t.turns()[1]!.opening).toContain(TITLE);
  }, 120_000);

  it("after /new, five old cards with later timestamps cannot crowd out the current cutoff", async () => {
    const f = await t.chat();
    t.play(async turn => {
      if (turn.number <= 5) await turn.card("confirmation", `Old permission ${turn.number}?`);
      else if (turn.number === 6) await turn.card("confirmation", TITLE);
      else await turn.final("Two spades deep.");
    });
    for (let i = 1; i <= 5; i++) {
      await f.send(`Ask for permission number ${i}.`);
      await turn(f, i);
    }
    expect(await f.cards()).toHaveLength(5);
    await checkReset(f, await f.send("/new"));
    await f.send(ORDER);
    await turn(f, 6);
    // Simulate clock skew on the new card only. Its run and the other five come from the real services.
    await t.db().update(issueThreadInteractions).set({ createdAt: new Date(0) })
      .where(eq(issueThreadInteractions.sourceRunId, t.turns()[5]!.runId));
    await f.send("How deep?");
    await turn(f, 7);
    const opening = t.turns()[6]!.opening;
    expect(told()[6]).toBe("note");
    expect(opening).toContain(TITLE);
    expect(opening).not.toContain("Old permission");
  }, 180_000);

  it("a question: the event says that Paperclip ended the turn exactly if the step after it was cut off", async () => {
    const f = await t.chat(false);
    let later = false;
    t.play(async turn => { await turn.card("questions", "Which colour?"); await turn.tool("tell-the-gardener"); later = true; await turn.final("The gardener knows."); await rests(turn, "I wait for the colour."); });
    await f.send("Ask me for the colour, and tell the gardener.");
    await f.ended();
    expect((await f.cards())[0], await f.dump()).toEqual({ kind: "ask_user_questions", status: "pending" });
    await checkCutoff(t.turns()[0]!.runId, later ? undefined : (await taskAndCard(f)).card.id);
  }, 120_000);

  it("a turn that the agent ends itself while its connection card waits: the report doesn't say that Paperclip ended it", async () => {
    const f = await t.chat(false);
    t.play(async turn => {
      // As the connection tool saves it. This card lets the turn go on to its own end.
      await t.db().insert(issueThreadInteractions).values({ companyId: f.companyId, issueId: f.issueId, createdByAgentId: f.agentId, sourceRunId: turn.runId, kind: "connection_intent", status: "pending",
        effectiveResolverPolicy: "human_only", continuationPolicy: "wake_assignee", title: "Connect the garden shop",
        payload: { version: 1, serviceSlug: "garden-shop", serviceName: "Garden shop", requestingAgentId: f.agentId, requestingAgentName: "Helper", phase: "requested" } });
      await turn.tool("tell-the-gardener");
    });
    await f.send("Connect the shop, then tell the gardener.");
    await f.ended();
    const [first] = t.turns();
    await checkCutoff(first!.runId);
    expect({ steps: first!.steps, cancelled: first!.cancelled, ...await report(first!.runId) }, await f.dump()).toEqual({
      steps: ["tell-the-gardener"], cancelled: false, summary: "Waiting for Connect the garden shop.", left: ["Resume after the durable interaction is resolved."] });
  }, 120_000);
});

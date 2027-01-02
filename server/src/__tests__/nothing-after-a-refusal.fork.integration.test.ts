// Fork integration test (real PostgreSQL, the real queue, heartbeat, executor, finalizer and Retry; a scripted provider that refuses as
// the Pi driver reports it): once a provider's own check has refused a turn, nothing starts by itself on the same model, in a task or in a
// chat, with or without a list of the company's own. The task stops, says who declined, and waits. What a person starts goes at once.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, describe, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, chatCompletionDeliveries, chatTaskHandoffs, heartbeatRuns, issueComments, issues, issueThreadInteractions, statusDecisions } from "@paperclipai/db";
import { errorHandler } from "../middleware/error-handler.js";
import { issueRoutes } from "../routes/issues.js";
import { deliverConversationComments } from "../services/agent-conversations.js";
import { chatCompletionDeliveryService } from "../services/chat-completion-delivery.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import type { heartbeatService } from "../services/heartbeat.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { issueService } from "../services/issues.js";
import { admitPersonStop } from "../services/native-runtime/native-person-stop-delivery.js";
import { enqueueWake } from "../services/native-runtime/status-decision-committer.js";
import { requestTaskRetry } from "../services/task-retry.js";
import { createOwnershipReportState, runOwnershipReconciliationPass } from "../services/recovery/ownership-invariant-report.js";
import { settingsChangeFixture, support, type Seeded } from "./helpers/settings-change-conversation.fork.js";

const FLAGGED = "This content was flagged for possible cybersecurity risk. If this seems wrong, try rephrasing your request.";
const DECLINED = "Provider declined this request.";
const SOL = "gateway/gpt-6.1-sol", OPUS = "gateway/claude-opus-5-5", SECOND_GPT = "gateway/gpt-6.2-sol", OTHER = "gateway/glm-6";
type Entries = readonly { from: string; to: string }[];
type Lists = Parameters<ReturnType<typeof instanceSettingsService>["updateGeneral"]>[0]["modelAfterRefusal"];

describe.skipIf(!support.supported)("nothing starts by itself after a refusal (fork)", () => {
  const { seed, expectStarted } = settingsChangeFixture();
  afterEach(() => vi.unstubAllEnvs());
  const models = (t: Seeded) => t.turns.map(turn => (turn.program.launch.provider as { model: string }).model);
  const task = async (t: Seeded) => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!;
  /** The cases share one company: each one that a list could change sets its own. */
  const listed = (t: Seeded, entries: Entries) => instanceSettingsService(t.db).updateGeneral({ modelAfterRefusal: { [t.companyId]: entries } as unknown as Lists });
  const reasonOf = async (t: Seeded) => {
    const [decision] = await t.db.select().from(statusDecisions).where(eq(statusDecisions.id, (await task(t)).lastStatusDecisionId!));
    return decision!.reasonCode;
  };
  /** The server's own passes over tasks that stand still. */
  async function passes(t: Seeded, server: ReturnType<typeof heartbeatService> = t.heartbeat) {
    for (let i = 0; i < 2; i++) {
      await settleUnrecoverableExecutions(t.db, new Date());
      await deliverReconciledExecutions(t.db, server.wakeup);
      await runOwnershipReconciliationPass(t.db, { state: createOwnershipReportState(), record: true });
      await server.reconcileStrandedAssignedIssues();
      await server.dispatchPendingNativeStatusWakeups();
      await server.promoteDueScheduledRetries(new Date());
      await server.resumeQueuedRuns();
      await server.drainActiveRunExecutions();
    }
  }
  const waiting = async (t: Seeded) => (await t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, t.agentId)))
    .filter(wake => ["queued", "claimed", "deferred_issue_execution"].includes(wake.status)).map(wake => wake.reason);

  const cases = ([["OpenAI's model", SOL, FLAGGED, "gpt-6\\.1-sol refused the task's text"], ["a Claude model", OPUS, DECLINED, "Claude Opus 5\\.5 refused the task's text"],
    ["a model of another maker", OTHER, DECLINED, "glm-6 refused the task's text"]] as const)
    .flatMap(([name, model, words, who]) => ["no list", "a list without an entry for it"].flatMap(list => [undefined, "I looked at the files."]
      .map(before => [name, list, before ? "after some work" : "before any work", { model, words, who, before }] as const)));
  it.each(cases)("%s, %s, refused %s: the task stops and says who declined, and a person's message starts it", async (_name, list, _when, { model, words, who, before }) => {
    const t = await seed({ bindAgent: false, model });
    await listed(t, list === "no list" ? [] : [{ from: SECOND_GPT, to: OPUS }]);
    expectStarted(await t.run(), null);
    t.gate.refuses = () => words;
    t.gate.speaksFirst = before;
    await t.run();
    await passes(t);

    expect(models(t), "one refused turn, and none after it").toEqual([model, model]);
    const held = await task(t);
    expect(held).toMatchObject({ status: "blocked", assigneeAdapterOverrides: null, unblockDescriptor: { owner: "board" } });
    expect(held.unblockDescriptor!.action).toMatch(new RegExp(`^${who} \\("${words}"\\)\\.(?: The company's list names no model after it\\.)? Choose another model for this task`));
    expect(await reasonOf(t)).toBe("provider_policy_refusal");
    expect(await waiting(t)).toEqual([]);

    t.gate.refuses = undefined;
    const answered = await t.message("I have changed the text. Please go on.");
    expect(answered!.row.status, answered!.row.error ?? "").toBe("succeeded");
    expect(models(t), "on the agent's own model").toEqual([model, model, model]);
  }, 120_000);

  it.each([[SOL, FLAGGED], [OPUS, DECLINED]])("work that is marked to stay on its model stops at the first refusal, also with a list (%s)", async (model, words) => {
    const t = await seed({ bindAgent: false, model });
    await listed(t, [{ from: SOL, to: OPUS }, { from: OPUS, to: SOL }]);
    await t.db.update(issues).set({ kvLabels: { "model-change": "never" } }).where(eq(issues.id, t.issueId));
    expectStarted(await t.run(), null);
    t.gate.refuses = () => words;
    t.gate.speaksFirst = "I looked at the files.";
    await t.run();
    await passes(t);
    expect(models(t)).toEqual([model, model]);
    expect(await task(t)).toMatchObject({ status: "blocked", unblockDescriptor: { action: expect.stringMatching(/ refused the task's text \(.*This work is marked to stay on its model\./) } });
  }, 120_000);

  it.each([undefined, "I looked at the files."])("a model that the company's list names still goes on (what the model said before: %s)", async before => {
    const t = await seed({ bindAgent: false, model: SOL });
    await listed(t, [{ from: SOL, to: OPUS }]);
    expectStarted(await t.run(), null);
    t.gate.refuses = launch => (launch.provider as { model: string }).model === SOL ? FLAGGED : null;
    t.gate.speaksFirst = before;
    await t.run();
    await passes(t);
    expect(models(t)).toEqual([SOL, SOL, OPUS]);
    expect((await task(t)).status).not.toBe("blocked");
  }, 120_000);

  it("an ordinary failure still gets its one more turn", async () => {
    const t = await seed({ bindAgent: false, model: SOL });
    expectStarted(await t.run(), null);
    t.gate.olderDriver = true;
    t.gate.refuses = () => t.turns.length < 3 ? "500 The server had an error while processing your request." : null;
    await t.run();
    expect(models(t)).toEqual([SOL, SOL, SOL]);
    expect((await task(t)).status).not.toBe("blocked");
  }, 120_000);

  it("the list is emptied after a task has changed its model: a flag in the middle of a later turn is not asked again either", async () => {
    const t = await seed({ bindAgent: false, model: OPUS });
    await listed(t, [{ from: OPUS, to: SOL }]);
    expectStarted(await t.run(), null);
    const refusing = (model: string, words: string) => { t.gate.refuses = launch => (launch.provider as { model: string }).model === model ? words : null; };
    refusing(OPUS, DECLINED);
    await t.run();
    t.gate.refuses = undefined;
    await listed(t, []);
    await t.run();
    refusing(SOL, FLAGGED);
    t.gate.speaksFirst = "I looked at the files.";
    await t.run();
    await passes(t);
    expect(models(t)).toEqual([OPUS, OPUS, SOL, SOL, SOL]);
    expect(await task(t)).toMatchObject({ status: "blocked", unblockDescriptor: { action: expect.stringMatching(/^gpt-6\.1-sol refused the task's text .*It went on once on gpt-6.1-sol\./) } });
  }, 120_000);

  /** Sent as a chat sends it: the message is saved, and its wake carries the message's own key. */
  const sends = async (t: Seeded, body: string) => {
    const comment = await issueService(t.db).addComment(t.issueId, body, { userId: t.owner }, { clientRequestId: randomUUID(), authorType: "user" });
    await deliverConversationComments(t.db, { id: t.issueId, companyId: t.companyId, conversationAgentId: t.agentId }, (agentId, options) => t.heartbeat.wakeup(agentId, options));
    return comment.id;
  };
  const settles = async (t: Seeded) => { await t.heartbeat.resumeQueuedRuns(); await t.heartbeat.drainActiveRunExecutions(); };
  const chat = async (before?: string, words = FLAGGED, model = SOL) => {
    const t = await seed({ bindAgent: false, model });
    await t.db.update(issues).set({ projectId: null, conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active" }).where(eq(issues.id, t.issueId));
    t.gate.refuses = () => words;
    t.gate.speaksFirst = before;
    return t;
  };

  describe("what others send to a refused task", () => {
    const REPORT = "A violet pond has 789 frogs.";
    /** A colleague's comment, and the wake that the route asks for. */
    const comments = async (t: Seeded) => {
      const [peer] = await t.db.insert(agents).values({ companyId: t.companyId, name: "Peer", role: "engineer", adapterType: "process", status: "idle" }).returning();
      const comment = await issueService(t.db).addComment(t.issueId, "My part is ready.", { agentId: peer!.id }, { clientRequestId: randomUUID(), authorType: "agent" });
      await t.heartbeat.wakeup(t.agentId, { reason: "issue_commented", source: "automation", triggerDetail: "system", requestedByActorType: "agent", requestedByActorId: peer!.id,
        payload: { issueId: t.issueId, commentId: comment.id, mutation: "comment" }, contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeReason: "issue_commented", wakeCommentId: comment.id } });
    };
    /** A child of the task is done, as the decision of the child's last run saves it. */
    const reports = async (t: Seeded) => {
      const child = randomUUID();
      await t.db.insert(issues).values({ id: child, parentId: t.issueId, companyId: t.companyId, title: "Count the frogs", status: "done", assigneeAgentId: t.agentId, responsibleUserId: t.owner });
      const parent = (await issueService(t.db).getWakeableParentAfterChildCompletion(t.issueId, { issueId: child, summary: REPORT }))!;
      const payload = { completedChildIssueId: child, nativeChildCompletionDecisionId: randomUUID(), childIssueIds: parent.childIssueIds, childIssueSummaries: parent.childIssueSummaries, childIssueSummaryTruncated: false, onboardingCompletion: false };
      await t.db.transaction(tx => enqueueWake({ tx: tx as unknown as typeof t.db, companyId: t.companyId, issueId: t.issueId, agentId: t.agentId, reason: "issue_children_completed",
        idempotencyKey: `issue_children_completed:${t.issueId}:${child}`, payload, contextSnapshot: payload }));
      await t.heartbeat.dispatchPendingNativeStatusWakeups();
    };
    /** A card that the task's agent has left open, and a colleague's answer to it over the task's own route. */
    const answers = async (t: Seeded) => {
      const [card] = await t.db.insert(issueThreadInteractions).values({ companyId: t.companyId, issueId: t.issueId, kind: "request_confirmation", status: "pending",
        continuationPolicy: "wake_assignee", createdByAgentId: t.agentId, payload: { version: 1, prompt: "Is the count of the frogs right?" } }).returning();
      const [peer] = await t.db.insert(agents).values({ companyId: t.companyId, name: "Lead", role: "ceo", adapterType: "process", status: "idle" }).returning();
      const [other] = await t.db.insert(issues).values({ companyId: t.companyId, title: "Look after the others", status: "in_progress", assigneeAgentId: peer!.id, responsibleUserId: t.owner }).returning();
      const [run] = await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: peer!.id, issueId: other!.id, status: "running", startedAt: new Date(), responsibleUserId: t.owner, contextSnapshot: { issueId: other!.id } }).returning();
      const actor = { type: "agent", source: "agent_jwt", companyId: t.companyId, agentId: peer!.id, runId: run!.id };
      const app = express().use(express.json(), (req, _res, next) => { req.actor = actor as never; next(); }).use("/api", issueRoutes(t.db, {} as never)).use(errorHandler);
      const answer = await request(app).post(`/api/issues/${t.issueId}/interactions/${card!.id}/accept`).send({});
      expect(answer.status, JSON.stringify(answer.body)).toBe(200);
      return card!.id;
    };
    it.each(["while the refused turn runs", "after it"])("an agent's answer to a card, %s, does not start it: the turn that a person starts has it", async when => {
      const t = await seed({ bindAgent: false, model: SOL });
      await listed(t, []);
      expectStarted(await t.run(), null);
      await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
      t.gate.refuses = () => FLAGGED;
      let card = "";
      if (when !== "after it") t.gate.duringTurn = async () => { t.gate.duringTurn = undefined; card = await answers(t); };
      await t.run();
      if (when === "after it") card = await answers(t);
      await passes(t);
      expect(models(t), "one refused turn").toEqual([SOL, SOL]);
      expect((await task(t)).status).toBe("blocked");
      t.gate.refuses = undefined;
      await t.message("Here is another text.");
      await passes(t);
      expect(models(t), "one turn for all of it").toEqual([SOL, SOL, SOL]);
      const told = t.turns[2]!.message;
      expect(told).toContain("Here is another text.");
      const given = (JSON.parse(told).task.prompt as string).split("\n").filter(line => line.startsWith('{"interactionOutcomes":')).map(line => JSON.parse(line).interactionOutcomes);
      expect(given, "the answer, once").toEqual([[{ id: card, kind: "request_confirmation", status: "accepted", result: expect.objectContaining({ outcome: "accepted" }) }]]);
      expect(await waiting(t)).toEqual([]);
    }, 120_000);

    it.each((["an agent's comment", "the report of a child that is done"] as const).flatMap(what => (["while the refused turn runs", "after it"] as const).map(when => [what, when] as const)))(
      "%s, %s, does not start it: the turn that a person starts has it", async (what, when) => {
        const t = await seed({ bindAgent: false, model: SOL });
        await listed(t, []);
        expectStarted(await t.run(), null);
        await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
        t.gate.refuses = () => FLAGGED;
        t.gate.speaksFirst = "I looked at the files.";
        const comes = () => what === "an agent's comment" ? comments(t) : reports(t);
        if (when !== "after it") t.gate.duringTurn = async () => { t.gate.duringTurn = undefined; await comes(); };
        await t.run();
        if (when === "after it") await comes();
        await passes(t);
        expect(models(t), "one refused turn").toEqual([SOL, SOL]);
        expect((await task(t)).status).toBe("blocked");
        t.gate.refuses = undefined;
        await t.message("Here is another text.");
        await passes(t);
        expect(models(t), "one turn for all of it").toEqual([SOL, SOL, SOL]);
        const told = t.turns[2]!.message;
        expect(told).toContain("Here is another text.");
        expect(told.split(what === "an agent's comment" ? "My part is ready." : REPORT), "once").toHaveLength(2);
        expect(await waiting(t)).toEqual([]);
      }, 120_000);

    it.each(["while the refused turn runs", "after it"])("both come, %s: the one turn that a person starts hears each of them exactly once", async when => {
      const t = await seed({ bindAgent: false, model: SOL });
      await listed(t, []);
      expectStarted(await t.run(), null);
      await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
      t.gate.refuses = () => FLAGGED;
      const both = async () => { await reports(t); await comments(t); };
      if (when !== "after it") t.gate.duringTurn = async () => { t.gate.duringTurn = undefined; await both(); };
      await t.run();
      if (when === "after it") await both();
      await passes(t);
      expect(models(t), "one refused turn").toEqual([SOL, SOL]);
      t.gate.refuses = undefined;
      await t.message("Here is another text.");
      await passes(t);
      await t.message("And one more.");
      await passes(t);
      expect(models(t), "a turn for each message of the person, and no other").toEqual([SOL, SOL, SOL, SOL]);
      const heard = (words: string) => t.turns.map(turn => turn.message.split(words).length - 1);
      expect(heard(REPORT)).toEqual([0, 0, 1, 0]);
      expect(heard("My part is ready.").slice(0, 3)).toEqual([0, 0, 1]);
      // After that the comment is a part of the task's thread, as the person's own message is.
      expect(heard("My part is ready.")).toEqual(heard("Here is another text."));
    }, 120_000);
  });

  it("an agent's review of finished work is refused: the server's own repair of a lost review does not ask the reviewer's model again", async () => {
    const t = await seed({ bindAgent: false, model: SOL });
    await listed(t, []);
    const [worker] = await t.db.select().from(agents).where(eq(agents.id, t.agentId)), reviewer = randomUUID();
    await t.db.insert(agents).values({ ...worker!, id: reviewer, name: "Reviewer", adapterConfig: { ...worker!.adapterConfig, model: OPUS } });
    t.gate.asksReviewOf = reviewer;
    t.gate.refuses = launch => (launch.provider as { model: string }).model === OPUS ? DECLINED : null;
    t.gate.speaksFirst = "I read the first page.";
    await t.run();
    await passes(t);
    expect(models(t)).toEqual([SOL, OPUS]);
    expect((await task(t)).status).toBe("in_review");
    // Ten minutes after a review turn that was lost, the server wakes the reviewer once more. This one was not lost.
    vi.useFakeTimers({ toFake: ["Date"], now: Date.now() + 11 * 60_000 });
    try { await t.heartbeat.reconcileStrandedAssignedIssues({ companyId: t.companyId, issueId: t.issueId }); } finally { vi.useRealTimers(); }
    await passes(t);
    expect(models(t)).toEqual([SOL, OPUS]);
  }, 120_000);

  describe("in a chat", () => {
    it.each([[SOL, FLAGGED, undefined], [SOL, FLAGGED, "I looked at the files."], [OPUS, DECLINED, undefined], [OPUS, DECLINED, "I looked at the files."]] as const)(
      "the refused message is not sent again, and the next one starts (%s: %s; said before: %s)", async (model, words, before) => {
        const t = await chat(before, words, model);
        // A list acts for tasks only.
        await listed(t, [{ from: SOL, to: OPUS }, { from: OPUS, to: SOL }]);
        await sends(t, "What is on today?");
        await settles(t);
        await passes(t);
        expect(models(t)).toEqual([model]);
        // Its own reason, where the decision is stored and on the run: not that of a turn that broke off twice.
        const [run] = await t.runs();
        expect(await t.db.select({ reason: statusDecisions.reasonCode }).from(statusDecisions).where(eq(statusDecisions.runId, run!.id))).toEqual([{ reason: "provider_policy_refusal" }]);
        expect(run!.resultJson).toMatchObject({ finalizationReasonCode: "provider_policy_refusal", providerFailure: { providerCode: "provider_policy_refusal", message: words } });
        expect((await task(t)).unblockDescriptor!.action).toMatch(model === SOL ? /^gpt-6\.1-sol refused this message \("This content/ : /^Claude Opus 5\.5 refused this message \("Provider declined/);

        t.gate.refuses = undefined;
        await sends(t, "And tomorrow?");
        await settles(t);
        expect(models(t)).toEqual([model, model]);
        await passes(t);
        expect(models(t), "nor later, when the chat goes on").toEqual([model, model]);
        expect((await task(t)).status).not.toBe("blocked");
      }, 120_000);

    it("a message that the person writes while the refused turn still runs starts at once after it, and once", async () => {
      const t = await chat("I looked at the files.");
      let written = false;
      t.gate.duringTurn = async () => { if (!written) { written = true; await sends(t, "And tomorrow?"); } };
      t.gate.refuses = () => t.turns.length === 1 ? FLAGGED : null;
      await sends(t, "What is on today?");
      await settles(t);
      expect(models(t)).toEqual([SOL, SOL]);
      expect(t.turns[1]!.message).toContain("And tomorrow?");
      await passes(t);
      expect(models(t)).toEqual([SOL, SOL]);
    }, 120_000);
  });

  describe("a chat hears of a finished task", () => {
    const service = (t: Seeded) => chatCompletionDeliveryService(t.db, { wakeup: t.heartbeat.wakeup as never });
    const handedOver = async (t: Seeded) => {
      const id = randomUUID();
      await t.db.insert(issues).values({ id, companyId: t.companyId, title: "Count the ledgers", status: "in_progress", identifier: `L-${id.slice(0, 6)}`, responsibleUserId: t.owner, createdByAgentId: t.agentId });
      await t.db.insert(chatTaskHandoffs).values({ companyId: t.companyId, taskId: id, conversationId: t.issueId, agentId: t.agentId, sessionGeneration: 0 });
      await issueService(t.db).update(id, { status: "done" });
      return id;
    };
    const delivery = async (t: Seeded, taskId: string) => (await t.db.select().from(chatCompletionDeliveries).where(and(eq(chatCompletionDeliveries.companyId, t.companyId), eq(chatCompletionDeliveries.taskId, taskId))))[0]!;
    /** The server's own passes over reports that are due, each time as if its wait were over. */
    const delivers = async (t: Seeded, taskId: string, times = 1) => {
      for (let i = 0; i < times; i++) {
        await t.db.update(chatCompletionDeliveries).set({ nextAttemptAt: new Date() }).where(eq(chatCompletionDeliveries.taskId, taskId));
        await service(t).sweepPending({ companyId: t.companyId, taskId });
        await passes(t);
      }
    };

    it.each(["while the refused turn runs", "after it"])("%s: the report waits until the person has gone on, and comes then", async when => {
      const t = await chat("I looked at the files.");
      let finished = "";
      if (when !== "after it") t.gate.duringTurn = async () => { t.gate.duringTurn = undefined; finished = await handedOver(t); await service(t).sweepPending({ companyId: t.companyId, taskId: finished }); };
      await sends(t, "What is on today?");
      await settles(t);
      finished ||= await handedOver(t);
      await delivers(t, finished, 6);
      expect(models(t), "no turn on top of the refused one").toEqual([SOL]);
      expect((await delivery(t, finished)).status, "it is not lost").toBe("pending");
      t.gate.refuses = undefined;
      await sends(t, "And tomorrow?");
      await settles(t);
      await delivers(t, finished, 2);
      expect(models(t)).toEqual([SOL, SOL, SOL]);
      expect((await t.runs()).at(-1)!.contextSnapshot?.wakeReason).toBe("chat_task_completed");
      expect((await delivery(t, finished)).status).not.toBe("pending");
    }, 120_000);

    it.each(["", ", and the server ends before the turn's line stands in the chat"])("the report's own text is refused%s: it is not sent again, neither now nor after the person's next message", async cut => {
      const t = await chat();
      t.gate.refuses = undefined;
      await sends(t, "What is on today?");
      await settles(t);
      t.gate.refuses = () => FLAGGED;
      const finished = await handedOver(t), name = `ends_${randomUUID().replaceAll("-", "")}`;
      if (cut) {
        await t.db.execute(sql.raw(`create function ${name}() returns trigger language plpgsql as $$begin raise exception 'the server ended'; end $$`));
        await t.db.execute(sql.raw(`create trigger ${name} before insert on issue_comments for each row when (NEW.author_type = 'agent') execute function ${name}()`));
      }
      await delivers(t, finished, 6);
      expect(models(t)).toEqual([SOL, SOL]);
      await t.db.execute(sql.raw(`drop function if exists ${name}() cascade`));
      t.gate.refuses = undefined;
      await sends(t, "And tomorrow?");
      await settles(t);
      await delivers(t, finished, 2);
      expect(models(t)).toEqual([SOL, SOL, SOL]);
      expect((await t.runs()).at(-1)!.contextSnapshot?.wakeReason).toBe("issue_commented");
    }, 120_000);
  });

  describe("two at once", () => {
    const begin = async () => {
      const t = await seed({ bindAgent: false, model: SOL });
      await listed(t, []);
      expectStarted(await t.run(), null);
      t.gate.speaksFirst = "I looked at the files.";
      t.gate.refuses = () => FLAGGED;
      return t;
    };
    const personsMessage = async (t: Seeded, body: string) => {
      const comment = await issueService(t.db).addComment(t.issueId, body, { userId: t.owner }, { clientRequestId: randomUUID(), authorType: "user" });
      await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", payload: { issueId: t.issueId, commentId: comment.id, mutation: "comment" },
        requestedByActorType: "user", requestedByActorId: t.owner, contextSnapshot: { issueId: t.issueId, taskId: t.issueId, commentId: comment.id, wakeCommentId: comment.id, source: "issue.comment", wakeReason: "issue_commented" } });
    };

    it.each(["", "true"])("two servers look at the refused task at the same moment: neither starts it (shared work: %s)", async shared => {
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", shared);
      const t = await begin(), other = t.startServer();
      await t.run();
      await Promise.all([passes(t), passes(t, other)]);
      expect(models(t)).toEqual([SOL, SOL]);
      expect((await task(t)).status).toBe("blocked");
    }, 180_000);

    it.each(["", "true"])("a person's message in the moment of the refusal starts the task at once, and once (shared work: %s)", async shared => {
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", shared);
      const t = await begin(), other = t.startServer();
      let written = false;
      t.gate.duringTurn = async () => { if (!written) { written = true; await personsMessage(t, "Please count the mangoes."); } };
      t.gate.refuses = () => t.turns.length === 2 ? FLAGGED : null;
      await t.run();
      await Promise.all([t.heartbeat.resumeQueuedRuns(), other.resumeQueuedRuns()]);
      await Promise.all([t.heartbeat.drainActiveRunExecutions(), other.drainActiveRunExecutions()]);
      expect(models(t)).toEqual([SOL, SOL, SOL]);
      expect(t.turns[2]!.message).toContain("Please count the mangoes.");
      expect((await task(t)).status).not.toBe("blocked");
      await Promise.all([passes(t), passes(t, other)]);
      expect(models(t)).toEqual([SOL, SOL, SOL]);
    }, 180_000);

    it("a person presses Retry on the refused run, twice at once: one turn, at once", async () => {
      const t = await begin();
      await t.run();
      expect(models(t)).toEqual([SOL, SOL]);
      t.gate.refuses = undefined;
      // As the route takes it (routes/issues.ts): the request is saved, and then admitted.
      const observedRunId = (await t.runs()).at(-1)!.id;
      const pressed = await Promise.all([1, 2].map(async () => {
        const receipt = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, observedRunId, idempotencyKey: randomUUID(), actorId: t.owner, actorSource: "session" });
        if (receipt.requestId) await t.heartbeat.resumeTaskRetry(t.companyId, receipt.requestId);
        return receipt;
      }));
      expect(pressed).toMatchObject([{ accepted: true }, { accepted: true }]);
      await t.heartbeat.resumeQueuedRuns();
      await t.heartbeat.drainActiveRunExecutions();
      expect(models(t)).toEqual([SOL, SOL, SOL]);
    }, 120_000);

    it("a person's Stop comes while the turn is refused after some work: nothing starts, and the task waits for the next message", async () => {
      const t = await begin();
      t.gate.duringTurn = async () => {
        const [run] = await t.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, t.agentId), eq(heartbeatRuns.status, "running")));
        if (run && t.turns.length === 2) await admitPersonStop(t.db, run, { pressedAt: new Date().toISOString(), userId: t.owner, requestId: null });
      };
      await t.run();
      await passes(t);
      expect(models(t)).toEqual([SOL, SOL]);
      t.gate.duringTurn = undefined; t.gate.refuses = undefined;
      await t.message("Please go on.");
      expect(models(t)).toEqual([SOL, SOL, SOL]);
    }, 120_000);
  });

  it("no notice of a change is written where nothing changed", async () => {
    const t = await seed({ bindAgent: false, model: OPUS });
    await listed(t, []);
    expectStarted(await t.run(), null);
    t.gate.refuses = () => DECLINED;
    await t.run();
    expect((await t.db.select().from(issueComments).where(and(eq(issueComments.issueId, t.issueId), eq(issueComments.authorType, "system")))).filter(comment => /goes on with/.test(comment.body))).toEqual([]);
  }, 120_000);
});

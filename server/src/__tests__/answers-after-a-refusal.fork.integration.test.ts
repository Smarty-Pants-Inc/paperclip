// Fork integration test (real PostgreSQL, the real queue, heartbeat, executor, finalizer, routes and answer delivery; a scripted provider
// that refuses as the Pi driver reports it): an answer to a card of a task whose text a model refused. A person's answer starts the task. An
// answer that no person gave starts nothing: it waits, is not lost, and the turn that a person starts is told of it once. The task says
// that it is a person's turn.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, heartbeatRuns, issueQuestionResponseDeliveries, issues, issueThreadInteractions } from "@paperclipai/db";
import { errorHandler } from "../middleware/error-handler.js";
import { issueRoutes } from "../routes/issues.js";
import { deliverConversationComments } from "../services/agent-conversations.js";
import { wakeConnectionIntentAfterResolution } from "../services/connection-intent-delivery.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import { issueService } from "../services/issues.js";
import { questionResponseDeliveryService } from "../services/question-response-delivery.js";
import { requestTaskRetry } from "../services/task-retry.js";
import { settingsChangeFixture, support, type Seeded } from "./helpers/settings-change-conversation.fork.js";

const FLAGGED = "This content was flagged for possible cybersecurity risk. If this seems wrong, try rephrasing your request.";
const SOL = "gateway/gpt-6.1-sol", OPUS = "gateway/claude-opus-5-5";
const HELD = "A card of this task is answered, but gpt-6.1-sol refused its text, and no turn has worked since. Choose another model for this task, or an agent on another model, then write again to go on.";
/** Longer ago than the two minutes for which the server's repair leaves an answer to its own wake. */
const LONG_AGO = () => new Date(Date.now() - 5 * 60_000);
type Kind = "a question" | "a confirmation";
const KINDS: Kind[] = ["a question", "a confirmation"], WHEN = ["while the refused turn runs", "after it"] as const;

describe.skipIf(!support.supported)("an answer to a card of a refused task (fork)", () => {
  const { seed, expectStarted } = settingsChangeFixture();
  /** This task's own turns: the cases share one company, and another one's run can be started here. */
  const turns = (t: Seeded) => t.turns.filter(turn => turn.program.launch.binding.agentId === t.agentId);
  const models = (t: Seeded) => turns(t).map(turn => (turn.program.launch.provider as { model: string }).model);
  const task = async (t: Seeded) => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!;
  const settles = async (t: Seeded) => {
    for (let i = 0; i < 2; i++) {
      await t.heartbeat.reconcileStrandedAssignedIssues({ companyId: t.companyId, issueId: t.issueId });
      await t.heartbeat.dispatchPendingNativeStatusWakeups();
      await t.heartbeat.resumeQueuedRuns();
      await t.heartbeat.drainActiveRunExecutions();
    }
  };
  const cards = (t: Seeded) => issueThreadInteractionService(t.db, { wakeup: t.heartbeat.wakeup as never });
  /** A card that the task's agent leaves open. Anyone may answer it. */
  const asks = async (t: Seeded, kind: Kind, title = "Is the count of the frogs right?") => {
    const [asker] = await t.runs();
    return (await cards(t).create({ id: t.issueId, companyId: t.companyId }, kind === "a question"
    ? { kind: "ask_user_questions", title, resolverPolicy: "anyone", continuationPolicy: "wake_assignee", sourceRunId: asker!.id, payload: { version: 1, questions: [{ id: "scope", prompt: title, selectionMode: "single", required: true,
      options: [{ id: "yes", label: "Yes" }, { id: "no", label: "No" }] }] } }
    : { kind: "request_confirmation", title, resolverPolicy: "anyone", continuationPolicy: "wake_assignee", sourceRunId: asker!.id, payload: { version: 1, prompt: title } }, { agentId: t.agentId })).id;
  };
  /** The answer over the task's own route. The route uses the same server and scripted provider as the task. */
  const answers = async (t: Seeded, card: string, kind: Kind, who: "an agent" | "a person" = "an agent") => {
    let actor: Record<string, unknown> = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: false, memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }] };
    if (who === "an agent") {
      const [peer] = await t.db.insert(agents).values({ companyId: t.companyId, name: "Lead", role: "ceo", adapterType: "process", status: "idle" }).returning();
      const [other] = await t.db.insert(issues).values({ companyId: t.companyId, title: "Look after the others", status: "in_progress", assigneeAgentId: peer!.id, responsibleUserId: t.owner }).returning();
      const [run] = await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: peer!.id, issueId: other!.id, status: "running", startedAt: new Date(), responsibleUserId: t.owner, contextSnapshot: { issueId: other!.id } }).returning();
      actor = { type: "agent", source: "agent_jwt", companyId: t.companyId, agentId: peer!.id, runId: run!.id };
    }
    const app = express().use(express.json(), (req, _res, next) => { req.actor = actor as never; next(); }).use("/api", issueRoutes(t.db, {} as never, { heartbeat: t.heartbeat })).use(errorHandler);
    const answer = await request(app).post(`/api/issues/${t.issueId}/interactions/${card}/${kind === "a question" ? "respond" : "accept"}`).send(kind === "a question" ? { answers: [{ questionId: "scope", optionIds: ["yes"] }] } : {});
    expect(answer.status, JSON.stringify(answer.body)).toBe(200);
  };
  const wakesOf = async (t: Seeded, card: string) => (await t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, t.agentId))).filter(wake => wake.payload?.interactionId === card || (wake.payload?._paperclipWakeContext as { interactionId?: string } | undefined)?.interactionId === card);
  /** Everything so far lies ten minutes further back, the refusal too: an answer of five minutes ago came after it. */
  const tenMinutesLater = async (t: Seeded) => {
    const back = (column: string) => `${column} = ${column} - interval '10 minutes'`, ours = `company_id = '${t.companyId}'`;
    await t.db.execute(sql.raw(`update heartbeat_run_events set ${back("created_at")} where ${ours}`));
    await t.db.execute(sql.raw(`update heartbeat_runs set ${["created_at", "started_at", "finished_at"].map(back).join(", ")} where ${ours}`));
  };
  /** What a turn was told of the task's answered cards. */
  const toldOf = (t: Seeded, turn: number) => (JSON.parse(turns(t)[turn]!.message).task.prompt as string).split("\n").filter(line => line.startsWith('{"interactionOutcomes":'))
    .flatMap(line => JSON.parse(line).interactionOutcomes as { id: string; status: string }[]).map(outcome => [outcome.id, outcome.status]);

  /** One turn that works, and then one whose text the model refuses. The next starts are answered. `status`: where the task stands before that turn. */
  const refused = async (options: { status?: "in_review" | "as it is"; before?: (t: Seeded) => Promise<unknown>; during?: (t: Seeded) => Promise<unknown> } = {}) => {
    const t = await seed({ bindAgent: false, model: SOL });
    await instanceSettingsService(t.db).updateGeneral({ modelAfterRefusal: { [t.companyId]: [] } });
    expectStarted(await t.run(), null);
    if (options.status !== "as it is") await t.db.update(issues).set({ status: options.status ?? "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
    await options.before?.(t);
    const before = turns(t).length;
    t.gate.leavesOpen = undefined;
    t.gate.refuses = () => turns(t).length === before + 1 ? FLAGGED : null;
    t.gate.duringTurn = async () => { t.gate.duringTurn = undefined; await options.during?.(t); };
    await t.heartbeat.wakeup(t.agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", requestedByActorType: "user", requestedByActorId: t.owner, payload: { issueId: t.issueId }, contextSnapshot: { issueId: t.issueId, taskId: t.issueId } });
    await t.heartbeat.resumeQueuedRuns();
    await t.heartbeat.drainActiveRunExecutions();
    expect((await t.runs()).find(run => run.id === turns(t)[before]!.runId)!.resultJson).toMatchObject({ finalizationReasonCode: "provider_policy_refusal" });
    return { t, count: before + 1 };
  };
  /** The same with a card that no person answers. */
  const answered = async (kind: Kind, when: typeof WHEN[number], options: Parameters<typeof refused>[0] = {}) => {
    let card = "";
    const start = await refused({ ...options, before: async t => { await options.before?.(t); card ||= await asks(t, kind); }, during: when === "after it" ? undefined : t => answers(t, card, kind) });
    if (when === "after it") await answers(start.t, card, kind);
    return { ...start, card };
  };

  describe("that no person gave waits", () => {
    it.each(KINDS.flatMap(kind => WHEN.map(when => [kind, when] as const)))("%s, answered %s: it is saved as a waiting wake, its delivery ends, and the turn that a person starts is told of it once", async (kind, when) => {
      const { t, card } = await answered(kind, when);
      const [saved, ...more] = await wakesOf(t, card);
      expect(more, "one wake").toEqual([]);
      expect(saved).toMatchObject({ status: "deferred_issue_execution", runId: null, requestedByActorType: "agent" });
      const delivery = async () => (await t.db.select().from(issueQuestionResponseDeliveries).where(eq(issueQuestionResponseDeliveries.interactionId, card)))[0];
      if (kind === "a question") {
        const first = await delivery(), service = questionResponseDeliveryService(t.db, { heartbeat: t.heartbeat });
        expect(first).toMatchObject({ status: "fallback_queued", lastErrorCode: null, acknowledgedAt: expect.any(Date) });
        for (let look = 0; look < 3; look++) await service.sweepPending();
        expect(await delivery(), "not tried again").toEqual(first);
      }
      await settles(t);
      expect(models(t), "no turn with the refused text").toEqual([SOL, SOL]);
      expect((await task(t)).status).toBe("blocked");
      // The person's turn leaves the task open: an answer that still waited would start one more.
      t.gate.leavesOpen = "review";
      await t.message("Here is another text.");
      await settles(t);
      expect(models(t), "one turn for all of it").toEqual([SOL, SOL, SOL]);
      expect(toldOf(t, 2)).toEqual([[card, kind === "a question" ? "answered" : "accepted"]]);
      expect(turns(t)[2]!.message).toContain("Here is another text.");
      expect(await wakesOf(t, card)).toMatchObject([{ id: saved!.id, status: "coalesced", runId: (await t.runs()).at(-1)!.id }]);
      // Once the next turn has accepted the answer, it is no longer owed to a fallback wake.
      if (kind === "a question") expect(await delivery()).toMatchObject({ status: "delivered", targetRunId: turns(t)[2]!.runId });
    }, 120_000);

    it("a person presses Retry instead: the same", async () => {
      const { t, card } = await answered("a confirmation", "after it");
      t.gate.leavesOpen = "review";
      const click = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner, actorSource: "session", observedRunId: (await t.runs()).at(-1)!.id, idempotencyKey: randomUUID() });
      expect(click.accepted).toBe(true);
      await t.heartbeat.resumeTaskRetry(t.companyId, click.requestId!);
      await settles(t);
      expect(models(t)).toEqual([SOL, SOL, SOL]);
      expect(toldOf(t, 2)).toEqual([[card, "accepted"]]);
      expect((await wakesOf(t, card)).map(wake => wake.status)).toEqual(["coalesced"]);
    }, 120_000);

    /** The server accepts it by itself, as its look at merged pull requests does. The merge is told to it: nothing is asked over the network. */
    const merges = async (t: Seeded, repo: string) => expect(await cards(t).sweepMergedPullRequestConfirmations([{ companyId: t.companyId, owner: "example", repo, number: 39 }])).toMatchObject({ accepted: 1, woken: 1 });
    it.each(["a task, and the turn that a person starts is told of it once", "a chat, and it has its turn after the person's"])("the server accepts it itself, because the pull request is merged: it does not start %s", async where => {
      const repo = `frogs-${randomUUID().slice(0, 8)}`, before = async (t: Seeded) => { if (where.startsWith("a chat"))
        await t.db.update(issues).set({ projectId: null, conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active" }).where(eq(issues.id, t.issueId)); };
      let card = "";
      const { t } = await refused({ before: async t => { await before(t); card = await asks(t, "a confirmation", `Merge example/${repo}#39?`); } });
      await merges(t, repo);
      await settles(t);
      expect(models(t)).toEqual([SOL, SOL]);
      expect(await wakesOf(t, card)).toMatchObject([{ status: "deferred_issue_execution", requestedByActorType: "system" }]);
      if (where.startsWith("a task")) {
        t.gate.leavesOpen = "review";
        await t.message("Here is another text.");
      } else {
        await issueService(t.db).addComment(t.issueId, "Here is another text.", { userId: t.owner }, { clientRequestId: randomUUID(), authorType: "user" });
        await deliverConversationComments(t.db, { id: t.issueId, companyId: t.companyId, conversationAgentId: t.agentId }, (agentId, options) => t.heartbeat.wakeup(agentId, options));
      }
      await settles(t);
      expect(turns(t)[2]!.message).toContain("Here is another text.");
      const [saved] = await wakesOf(t, card), started = (await t.runs()).filter(run => run.id === saved!.runId);
      if (where.startsWith("a task")) {
        expect(models(t)).toEqual([SOL, SOL, SOL]);
        expect(toldOf(t, 2)).toEqual([[card, "accepted"]]);
      } else expect(started, "a turn of its own").toMatchObject([{ contextSnapshot: { interactionId: card } }]);
    }, 120_000);

    it.each(["waits", "was saved without its wake"])("the server's repair of answers that never came does not start the task with one that %s", async how => {
      let card = "";
      const { t } = await refused({ status: "in_review", before: async t => { card = await asks(t, "a confirmation"); } });
      await tenMinutesLater(t);
      if (how === "waits") {
        await answers(t, card, "a confirmation");
        // A person has set the task back to review.
        await t.db.update(issues).set({ status: "in_review", unblockDescriptor: null }).where(eq(issues.id, t.issueId));
        await t.db.update(issueThreadInteractions).set({ resolvedAt: LONG_AGO() }).where(eq(issueThreadInteractions.id, card));
      } else await t.db.update(issueThreadInteractions).set({ status: "accepted", resolvedByAgentId: t.agentId, resolvedAt: LONG_AGO(), result: { version: 1, outcome: "accepted" } as never }).where(eq(issueThreadInteractions.id, card));
      for (let look = 0; look < 3; look++) await settles(t);
      expect(models(t)).toEqual([SOL, SOL]);
      expect((await wakesOf(t, card)).map(wake => wake.status)).toEqual(["deferred_issue_execution"]);
      if (how !== "waits") expect(await task(t)).toMatchObject({ status: "blocked", unblockDescriptor: { action: HELD } });
    }, 120_000);
  });

  describe("the task says that it is a person's turn", () => {
    it.each(WHEN)("it was in review for the card, answered %s", async when => {
      const { t } = await answered("a confirmation", when, { status: "in_review" });
      const says = { status: "blocked", unblockDescriptor: { owner: "board", action: HELD } };
      expect(await task(t), "at once").toMatchObject(says);
      await settles(t);
      expect(await task(t)).toMatchObject(says);
      expect(models(t)).toEqual([SOL, SOL]);
    }, 120_000);

    it.each(WHEN)("its agent had reported that it waits for the card, answered %s", async when => {
      const waitsFor = "Answer the question about the frogs.";
      let card = "";
      const before = async (t: Seeded) => {
        await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
        card = await asks(t, "a question");
        t.gate.leavesOpen = { waitsFor };
        await t.message("I will answer shortly.");
        expect(await task(t)).toMatchObject({ status: "blocked", unblockDescriptor: { action: waitsFor } });
      };
      const { t, count } = await refused({ status: "as it is", before, during: when === "after it" ? undefined : t => answers(t, card, "a question") });
      if (when === "after it") await answers(t, card, "a question");
      await settles(t);
      expect(await task(t)).toMatchObject({ status: "blocked", unblockDescriptor: { owner: "board", action: expect.stringMatching(/^gpt-6\.1-sol refused the task's text /) } });
      expect(turns(t)).toHaveLength(count);
    }, 120_000);

    it.each(WHEN.flatMap(when => [1, 2].map(count => [when, count] as const)))("an independent review wake still covers the task %s (held answers: %i)", async (when, count) => {
      let first = "", second = "";
      const respond = async (task: Seeded) => {
        await answers(task, first, "a confirmation");
        if (second) await answers(task, second, "a question");
      };
      const { t } = await refused({ status: "in_review", before: async task => {
        first = await asks(task, "a confirmation");
        if (count === 2) second = await asks(task, "a question", "Is the report good?");
      }, during: async task => {
        await task.db.insert(agentWakeupRequests).values({ companyId: task.companyId, agentId: task.agentId,
          source: "automation", reason: "issue_review_path_lost", status: "queued",
          payload: { issueId: task.issueId }, idempotencyKey: `review:${randomUUID()}` });
        if (when !== "after it") await respond(task);
      } });
      if (when === "after it") await respond(t);
      expect(await task(t)).toMatchObject({ status: "in_review", unblockDescriptor: null });
      expect(models(t)).toEqual([SOL, SOL]);
    }, 120_000);

    it.each(["during", "split", "after"])("two answers held by the same refusal are not reviewers: %s", async timing => {
      let first = "", second = "";
      const { t } = await refused({ status: "in_review", before: async task => {
        first = await asks(task, "a confirmation");
        second = await asks(task, "a question", "Is the report good?");
      }, during: async task => {
        if (timing !== "after") await answers(task, first, "a confirmation");
        if (timing === "during") await answers(task, second, "a question");
      } });
      if (timing === "after") await answers(t, first, "a confirmation");
      if (timing !== "during") {
        expect((await task(t)).status, "a card is still open").toBe("in_review");
        await answers(t, second, "a question");
      }
      const immediate = (await task(t)).status;
      await settles(t);
      const settled = (await task(t)).status;
      expect(models(t)).toEqual([SOL, SOL]);
      for (const id of [first, second]) expect(await wakesOf(t, id)).toMatchObject([{ status: "deferred_issue_execution", runId: null }]);
      await t.message("Here is another text.");
      await settles(t);
      expect(models(t)).toEqual([SOL, SOL, SOL]);
      expect(toldOf(t, 2).sort()).toEqual([[first, "accepted"], [second, "answered"]].sort());
      for (const id of [first, second]) expect(await wakesOf(t, id)).toMatchObject([{ status: "coalesced", runId: turns(t)[2]!.runId }]);
      expect({ immediate, settled }).toEqual({ immediate: "blocked", settled: "blocked" });
    }, 120_000);

    it("three answers held one after the other are not reviewers either", async () => {
      let first = "", second = "";
      const { t } = await refused({ status: "in_review", before: async task => {
        first = await asks(task, "a confirmation");
        second = await asks(task, "a question", "Is the report good?");
      }, during: task => answers(task, first, "a confirmation") });
      const third = await asks(t, "a confirmation", "Is the pond open?");
      await answers(t, second, "a question");
      await settles(t);
      expect((await task(t)).status, "the last card is still open").toBe("in_review");
      await answers(t, third, "a confirmation");
      expect(await task(t)).toMatchObject({ status: "blocked", unblockDescriptor: { owner: "board", action: HELD } });
      await t.message("Here is another text.");
      await settles(t);
      expect(models(t)).toEqual([SOL, SOL, SOL]);
      expect(toldOf(t, 2).map(([id]) => id).sort()).toEqual([first, second, third].sort());
    }, 120_000);

    it.each(WHEN)("one answer is held %s, and a person answers the other card: one turn is told of both", async when => {
      let first = "", second = "";
      const { t } = await refused({ status: "in_review", before: async task => {
        first = await asks(task, "a confirmation");
        second = await asks(task, "a question", "Is the report good?");
      }, during: async task => { if (when !== "after it") await answers(task, first, "a confirmation"); } });
      if (when === "after it") await answers(t, first, "a confirmation");
      await answers(t, second, "a question", "a person");
      await settles(t);
      expect(models(t)).toEqual([SOL, SOL, SOL]);
      expect(toldOf(t, 2).sort()).toEqual([[first, "accepted"], [second, "answered"]].sort());
    }, 120_000);

    it("somebody else still has its review: it stays there", async () => {
      const { t } = await answered("a confirmation", "after it", { status: "in_review", before: async t => { await asks(t, "a question", "Is the report good?"); } });
      await settles(t);
      expect(await task(t)).toMatchObject({ status: "in_review" });
      expect(models(t)).toEqual([SOL, SOL]);
    }, 120_000);

    it("it is blocked for something else: that reason stays", async () => {
      const { t, card } = await refused({ before: async () => undefined }).then(async start => ({ ...start, card: await asks(start.t, "a confirmation") }));
      const reason = { owner: "board" as const, action: "Wait until the pond is open." };
      await t.db.update(issues).set({ unblockDescriptor: reason }).where(eq(issues.id, t.issueId));
      await answers(t, card, "a confirmation");
      expect(await task(t)).toMatchObject({ status: "blocked", unblockDescriptor: reason });
    }, 120_000);
  });

  describe("of a person starts the task at once, as before", () => {
    it.each(KINDS.flatMap(kind => WHEN.map(when => [kind, when] as const)))("%s, answered %s", async (kind, when) => {
      let card = "";
      const { t } = await refused({ status: "in_review", before: async t => { card = await asks(t, kind); }, during: when === "after it" ? undefined : t => answers(t, card, kind, "a person") });
      if (when === "after it") await answers(t, card, kind, "a person");
      await settles(t);
      expect(models(t)).toEqual([SOL, SOL, SOL]);
      expect((await wakesOf(t, card)).map(wake => wake.status)).not.toContain("deferred_issue_execution");
    }, 120_000);

    /** An open card, and a person's yes to it that is saved without its wake. */
    const agrees = async (t: Seeded, card: string, outcome: "accepted" | "connected" = "accepted") => (await t.db.update(issueThreadInteractions).set({ status: "accepted", resolvedByUserId: t.owner, resolvedAt: LONG_AGO(), result: outcome === "connected" ? { version: 1, outcome, connectionId: randomUUID() } : { version: 1, outcome } })
      .where(eq(issueThreadInteractions.id, card)).returning())[0]!;
    it.each(["the approval of a tool", "a new connection"])("%s", async what => {
      let open = "";
      const { t } = await refused({ status: "in_review", before: async t => {
        open = await asks(t, "a confirmation", "Send it?");
        if (what === "a new connection") await t.db.update(issueThreadInteractions).set({ kind: "connection_intent", addresseeUserId: t.owner,
          payload: { version: 1, serviceSlug: "calendar", serviceName: "Calendar", requestingAgentId: t.agentId,
            requestingAgentName: "Worker", phase: "requested" } }).where(eq(issueThreadInteractions.id, open));
      } });
      const card = await agrees(t, open, what === "a new connection" ? "connected" : "accepted");
      if (what === "a new connection") await wakeConnectionIntentAfterResolution(t.heartbeat as never, { loaded: { issue: await task(t), interaction: card }, status: "accepted", actorId: t.owner });
      else {
        // The wake that the delivery of an approved tool call asks for.
        const context = { issueId: t.issueId, taskId: t.issueId, interactionId: card.id, interactionKind: "request_confirmation", interactionStatus: "accepted" };
        await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: t.owner, allowRunCoalescing: false,
          payload: { ...context, mutation: "interaction" }, contextSnapshot: { ...context, wakeReason: "issue_commented", source: "tool_action_review" } });
      }
      await settles(t);
      expect(models(t)).toEqual([SOL, SOL, SOL]);
    }, 120_000);

    it("the server's repair still brings in one whose wake was lost", async () => {
      let open = "";
      const { t } = await refused({ status: "in_review", before: async t => { open = await asks(t, "a confirmation"); } });
      await tenMinutesLater(t);
      await agrees(t, open);
      await settles(t);
      expect(models(t)).toEqual([SOL, SOL, SOL]);
    }, 120_000);
  });

  it("the refused text no longer stands, because the agent runs on another model now: an agent's answer starts the task as before", async () => {
    let card = "";
    const { t } = await refused({ status: "in_review", before: async t => { card = await asks(t, "a confirmation"); } });
    await t.saveSettings({ model: OPUS });
    await answers(t, card, "a confirmation");
    await settles(t);
    expect(models(t)).toEqual([SOL, SOL, OPUS]);
    expect((await t.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, t.agentId), eq(agentWakeupRequests.status, "deferred_issue_execution"))))).toEqual([]);
  }, 120_000);
});

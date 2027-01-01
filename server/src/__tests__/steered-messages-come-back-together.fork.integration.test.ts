// test-budget:allow-standalone-db: fork-only cases for what a cut turn gives back of the messages that were steered into it.
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, asc, eq, inArray, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues,
  nativeRunFinalizations } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { createWakeQueue, type WakeQueueDeps } from "../modules/wake-queue/index.js";
import { headlessQueuesEventsRoutes } from "../routes/headless-queues-events.js";
import { issueRoutes } from "../routes/issues.js";
import { unnamedExecutionWait } from "../services/deferred-execution-wait.js";
import { heartbeatService } from "../services/heartbeat.js";
import { callbacks } from "../services/heartbeat/__tests__/run-control-fixtures.js";
import { shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake } from "../services/heartbeat/queue.js";
import { createHeartbeatRunControl } from "../services/heartbeat/run-control.js";
import { mergeCoalescedContextSnapshot } from "../services/heartbeat/run-preparation.js";
import { createHeartbeatRunState } from "../services/heartbeat/run-state.js";
import { questionResponseDeliveryService } from "../services/question-response-delivery.js";
import { steeredOpeningInstruction } from "../services/queued-comment-steering.js";

// A person writes to an agent while it works. The messages go into the running turn, and their own requests are done. When that turn ends without an
// answer to them, they come back: together, in one turn, in the order they were written, and none of them twice. A question that the agent put up
// takes them with it, however the agent put it up. Real PostgreSQL, routes, wake queue and answer delivery; the turn itself is written down as the
// run's events, as Pi's driver writes them.
const support = await getEmbeddedPostgresTestSupport();
const QUESTION = { kind: "ask_user_questions", continuationPolicy: "wake_assignee", payload: { version: 1, questions: [{ id: "bed", prompt: "Which bed?",
  selectionMode: "single", options: [{ id: "north", label: "North" }, { id: "south", label: "South" }] }] } };
const CONFIRMATION = { kind: "request_confirmation", continuationPolicy: "wake_assignee", payload: { version: 1, prompt: "Plant the north bed?" } };

(support.supported ? describe : describe.skip).each([["one server", ""], ["several servers", "true"]])("messages that were steered into a turn that was cut (%s)", (_name, shared) => {
  let db: ReturnType<typeof createDb>, temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("steered-together-");
    db = createDb(temporary.connectionString);
  }, 120_000);
  beforeEach(() => vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", shared));
  afterEach(() => vi.unstubAllEnvs());
  afterAll(async () => { await db?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

  async function chat() {
    const companyId = randomUUID(), agentId = randomUUID(), userId = `person-${randomUUID()}`, began = Date.now() - 600_000;
    await db.insert(authUsers).values({ id: userId, name: "Person", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Garden", issuePrefix: `G${companyId.slice(0, 7)}`, defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Gardener", status: "idle", adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc" },
      runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
    const [issue] = await db.insert(issues).values({ companyId, title: "Chat", status: "in_progress", assigneeAgentId: agentId, conversationAgentId: agentId,
      conversationUserId: userId, conversationState: "active" }).returning();
    const issueId = issue!.id, inChat = and(eq(heartbeatRuns.companyId, companyId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`);
    // Another task's run keeps the agent's one place, so what the chat starts next stays queued and can be read.
    await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", invocationSource: "on_demand", startedAt: new Date() });
    const names = new Map<string, string>(), name = (id: unknown) => names.get(String(id)) ?? String(id);
    let clock = began;
    const at = (seconds: number) => new Date(clock += seconds * 1_000);
    const comment = async (label: string) => {
      const id = randomUUID(), createdAt = at(5);
      names.set(id, label);
      await db.insert(issueComments).values({ id, companyId, issueId, authorType: "user", authorUserId: userId, body: `Message ${label}`, createdAt, updatedAt: createdAt });
      return { id, createdAt };
    };
    const as = (actor: Record<string, unknown>) => {
      const app = express();
      app.use(express.json(), (req, _res, next) => { (req as unknown as { actor: unknown }).actor = actor; next(); });
      app.use("/api", headlessQueuesEventsRoutes(db, { deploymentMode: "authenticated" } as never), issueRoutes(db, {} as never, {}), errorHandler);
      return request(app);
    };
    const person = as({ type: "board", userId, companyIds: [companyId], source: "session", isInstanceAdmin: true });
    const resolveSessionBeforeForWakeup: WakeQueueDeps["resolveSessionBeforeForWakeup"] = async ({ agentId: id, taskKey }) => {
      const [agent] = await db.select().from(agents).where(eq(agents.id, id));
      return agent && taskKey ? createHeartbeatRunState(db).resolveSessionBeforeForWakeup(agent, taskKey) : null;
    };
    const release = createWakeQueue(db, {
      resolveResponsibleUserId: async () => userId, getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }), resolveSessionBeforeForWakeup,
      wakeAdmissionHelpers: { filterZombieCoalesceTarget: async (_tx: unknown, run: unknown) => run as never,
        mergeCoalescedContextSnapshot, shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake },
      recovery: { escalateStrandedAssignedIssue: async () => undefined, escalateStrandedRecoveryIssueInPlace: async () => undefined },
    } as never).releaseIssueExecution;

    /** A live turn of the chat: `runId` for one that the queue started, else a new one that the opening starts. */
    async function turn(opening: { id: string } | null, runId: string = randomUUID()) {
      const turnId = randomUUID(), sourceRun = eq(heartbeatRuns.id, runId);
      let seq = 0, steered = 0;
      const live = { status: "running", runtimeMode: "native" as const, driverKind: "pi_rpc", nativeIssueId: issueId, responsibleUserId: userId, startedAt: new Date() };
      if (opening) await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "on_demand", createdAt: at(1), ...live, resultJson: {},
        contextSnapshot: { issueId, taskId: issueId, wakeCommentId: opening.id, wakeCommentIds: [opening.id], conversationSessionGeneration: issue!.conversationSessionGeneration } });
      else await db.update(heartbeatRuns).set({ ...live, resultJson: {}, contextSnapshot: sql`${heartbeatRuns.contextSnapshot} || ${JSON.stringify({
        conversationSessionGeneration: issue!.conversationSessionGeneration })}::jsonb` }).where(sourceRun);
      await db.update(issues).set({ executionRunId: runId, status: "in_progress", conversationState: "active" }).where(eq(issues.id, issueId));
      await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "executing" });
      const event = async (eventType: string, itemId: string | null, kind: string | null, more: Record<string, unknown> = {}) => {
        await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: ++seq, eventType, sourceEventId: `${runId}:${seq}`,
          payload: { prpEvent: { turnId, ...(itemId ? { itemId } : {}), payload: { ...(kind ? { kind } : {}), ...more } } } });
        return `${runId}:${seq}`;
      };
      await event("turn.started", null, null);
      await event("item.started", `${turnId}:input:opening`, "userMessage");
      const own = as({ type: "agent", agentId, companyId, runId, source: "agent_jwt" });
      const mergeResult = (value: Record<string, unknown>) => db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify(value)}::jsonb` }).where(sourceRun);
      return { runId, event,
        /** A message that goes into the turn: its own request is done, as the driver's receipt leaves it. */
        async steer(label: string, key?: string) {
          const { id, createdAt } = await comment(label), acknowledgedAt = at(1), context = { issueId, taskId: issueId, source: "issue.comment", wakeReason: "issue_commented",
            commentId: id, wakeCommentId: id, wakeCommentIds: [id] };
          const note = await steeredOpeningInstruction(db, { companyId, runId, messageId: id });
          const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", triggerDetail: "manual", reason: "issue_commented", status: "cancelled",
            requestedByActorType: "user", requestedByActorId: userId, requestedAt: createdAt, finishedAt: acknowledgedAt, idempotencyKey: key ?? `conversation-comment:${id}`,
            payload: { issueId, commentId: id, _paperclipWakeContext: context } }).returning();
          const [run] = await db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(sourceRun);
          await mergeResult({ queuedSteeringAcknowledgements: { ...(run!.result?.queuedSteeringAcknowledgements as object | undefined), [id]: { status: "acknowledged", queueId: wake!.id, turnId,
            acknowledgedAt: acknowledgedAt.toISOString(), afterEventSeq: seq, ...(note?.combinedOpeningId ? { combinedOpeningId: note.combinedOpeningId } : {}) } } });
          await event("item.started", `${turnId}:input:${id}`, "userMessage");
          steered++;
          return { id, note };
        },
        /** A card that a script of the agent puts up through the API, from inside one tool call. */
        async card(body: Record<string, unknown> = QUESTION, during?: () => Promise<unknown>, background = false) {
          const call = `script-${seq}`;
          await event("item.started", call, "dynamicToolCall");
          if (background) await event("item.completed", call, "dynamicToolCall");
          await during?.();
          const made = await own.post(`/api/issues/${issueId}/interactions`).send(body);
          expect(made.status, JSON.stringify(made.body)).toBe(201);
          return made.body.id as string;
        },
        withdraw: async (cardId: string) => expect((await own.post(`/api/issues/${issueId}/interactions/${cardId}/withdraw`).send({})).status).toBeLessThan(300),
        givenBack: async () => Object.keys((await db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(sourceRun))[0]!.result?.steeredWakeReleases as object ?? {}).map(name),
        /** The run has ended, and its reply isn't written down yet. */
        async finishes() {
          await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(sourceRun);
          await db.update(nativeRunFinalizations).set({ phase: "committed" }).where(eq(nativeRunFinalizations.runId, runId));
          await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, issueId));
        },
        /** The final that names the messages it answers, as the run's end saves it. */
        async replies(answers: string[]) {
          const sourceEventId = await event("item.completed", `${turnId}:final`, "agentMessage", { channel: "final", answers }), commentId = randomUUID();
          await db.insert(issueComments).values({ id: commentId, companyId, issueId, authorType: "agent", authorAgentId: agentId, createdByRunId: runId, body: "All answered.", createdAt: new Date() });
          await mergeResult({ presentationDecision: { chosenSource: "final_agent_message", commentAction: "create", commentId, sourceEventId },
            continuousReplies: { final: { commentId, questionCommentIds: answers, sourceEventId } } });
        },
        async ends(status: "succeeded" | "failed" = "succeeded", times = 2) {
          // The run's end has said what stands in the chat for it, before anybody looks at what waits.
          await db.update(heartbeatRuns).set({ resultJson: sql`jsonb_build_object('presentationDecision', jsonb_build_object('chosenSource', 'none', 'commentAction', 'none')) || coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb)` }).where(sourceRun);
          await db.update(heartbeatRuns).set({ status, finishedAt: new Date() }).where(sourceRun);
          await db.update(nativeRunFinalizations).set({ phase: "committed" }).where(eq(nativeRunFinalizations.runId, runId));
          for (let n = 0; n < times; n++) await release({ companyId, runId, now: new Date(), suppressImmediateRecovery: true });
        },
      };
    }
    return { companyId, issueId, comment, turn, name,
      /** The runs that wait to start, with the messages each is for, and the requests that wait for a run. */
      async next() {
        const runs = await db.select({ id: heartbeatRuns.id, context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(and(inChat, eq(heartbeatRuns.status, "queued"))).orderBy(asc(heartbeatRuns.createdAt));
        const waiting = await db.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
          inArray(agentWakeupRequests.status, ["deferred_issue_execution", "queued"]), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`, sql`${agentWakeupRequests.runId} is null`));
        const ids = (context: Record<string, any> | null | undefined, key: string) => (Array.isArray(context?.[key]) ? context![key] as string[] : []).map(name);
        return { runs: runs.map(run => ({ id: run.id, card: run.context?.interactionId ?? null, messages: ids(run.context, "wakeCommentIds"), carried: ids(run.context, "carriedQuestionCommentIds") })),
          waiting: waiting.map(wake => ids(wake.payload?._paperclipWakeContext as Record<string, any>, "wakeCommentIds")) };
      },
      async send(body: string) {
        const sent = await person.post(`/api/issues/${issueId}/comments`).send({ body, clientRequestId: randomUUID() });
        expect(sent.status, JSON.stringify(sent.body)).toBe(201);
      },
      waits: async () => (await db.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
        eq(agentWakeupRequests.status, "deferred_issue_execution")))).map(wake => (wake.payload?.executionWait ?? {}) as { reason?: string; message?: string }),
      /** Another worker's look at what waits. */
      look: () => heartbeatService(db).resumeDeferredExecutionReceipts({ companyId }),
      putAway: (cardId: string) => person.post(`/api/issues/${issueId}/interactions/${cardId}/dismiss`).send({}).expect(200),
      skip: (cardId: string) => person.post(`/api/issues/${issueId}/interactions/${cardId}/skip`).send({}).expect(200),
      async answer(cardId: string) {
        await person.post(`/api/issues/${issueId}/interactions/${cardId}/respond`).send({ answers: [{ questionId: "bed", optionIds: ["north"] }] }).expect(200);
        await questionResponseDeliveryService(db, { heartbeat: heartbeatService(db) }).deliver(cardId);
      },
    };
  }

  it.each(["succeeded", "failed"] as const)("come back as one turn, with the message that opened it, in the order they were written (the run %s)", async status => {
    const c = await chat(), t = await c.turn(await c.comment("one"));
    for (const label of ["two", "three", "four"]) await t.steer(label);
    await t.ends(status);
    const next = await c.next();
    expect(next.runs.map(run => run.messages)).toEqual([["one", "two", "three", "four"]]);
    expect(next.waiting).toEqual([]);
  }, 60_000);

  it("leave a channel's message on its own request, which only the channel admits again", async () => {
    const c = await chat(), t = await c.turn(await c.comment("one"));
    await t.steer("two");
    await t.steer("three", `chat-inbound:${randomUUID()}`);
    await t.steer("four");
    await t.ends();
    const next = await c.next();
    expect(next.runs.map(run => run.messages)).toEqual([["one", "two", "four"]]);
    expect(next.waiting).toEqual([["three"]]);
  }, 60_000);

  it.each([["a question", QUESTION], ["a confirmation", CONFIRMATION]] as const)("wait on %s that a script of the agent put up, and nothing starts before its answer", async (_kind, body) => {
    const c = await chat(), t = await c.turn(await c.comment("one"));
    await t.steer("two");
    await t.steer("three");
    const card = await t.card(body);
    await t.ends();
    expect(await c.next()).toEqual({ runs: [], waiting: [] });
    if (body !== QUESTION) return;
    await c.answer(card);
    const next = await c.next();
    expect(next.runs).toHaveLength(1);
    expect(next.runs[0]!.card).toBe(card);
    expect([...new Set([...next.runs[0]!.messages, ...next.runs[0]!.carried])]).toEqual(["one", "two", "three"]);
    expect(next.waiting).toEqual([]);
  }, 60_000);

  it("come back together when the turn after the answer is cut as well", async () => {
    const c = await chat(), t = await c.turn(await c.comment("one"));
    await t.steer("two");
    const card = await t.card();
    await t.ends();
    await c.answer(card);
    const after = await c.turn(null, (await c.next()).runs[0]!.id);
    await after.steer("three");
    await after.ends();
    const next = await c.next();
    expect(next.runs.map(run => run.messages)).toEqual([["one", "two", "three"]]);
    expect(next.waiting).toEqual([]);
  }, 60_000);

  // Nobody writes while the turn after the answer works, and it ends without a reply.
  it.each(["a second question, put away", "a second question, answered", "nothing"])("are kept through the turn after the answer, then %s", async then => {
    const c = await chat(), t = await c.turn(await c.comment("one"));
    await t.steer("two");
    const card = await t.card();
    await t.ends();
    await c.answer(card);
    const after = await c.turn(null, (await c.next()).runs[0]!.id), second = then === "nothing" ? null : await after.card();
    await after.ends();
    if (second) {
      expect(await c.next(), "nothing starts while the question waits").toEqual({ runs: [], waiting: [] });
      await (then.endsWith("answered") ? c.answer(second) : c.putAway(second));
      await c.look();
    }
    const next = await c.next();
    expect(next.runs.map(run => [...new Set([...run.messages, ...run.carried])])).toEqual([["one", "two"]]);
    expect(next.waiting).toEqual([]);
  }, 60_000);

  it.each(["answered", "put away", "skipped", "taken back"])("are kept when they opened a turn together and its question is %s while the turn still works", async then => {
    const c = await chat(), t = await c.turn(await c.comment("one"));
    await t.steer("two");
    await t.ends();
    const both = await c.turn(null, (await c.next()).runs[0]!.id), card = await both.card();
    await (then === "answered" ? c.answer(card) : then === "skipped" ? c.skip(card) : then === "taken back" ? both.withdraw(card) : c.putAway(card));
    await both.ends();
    await c.look();
    const next = await c.next(), heard = [...next.runs.flatMap(run => [...run.messages, ...run.carried]), ...next.waiting.flat()];
    expect([...new Set(heard)].sort(), JSON.stringify(next)).toEqual(["one", "two"]);
    if (then === "answered") expect(next.runs[0]!.card, "the answer goes first").toBe(card);
  }, 60_000);

  it("are kept when they opened a turn together and its question is put away in the very moment that turn ends", async () => {
    const c = await chat(), t = await c.turn(await c.comment("one"));
    await t.steer("two");
    await t.ends();
    const both = await c.turn(null, (await c.next()).runs[0]!.id), card = await both.card();
    // The dismissal is written and not committed yet, and the turn's end waits for the card.
    await db.execute(sql.raw(`create or replace function hold_dismissal() returns trigger language plpgsql as $$
      begin if new.id = '${card}' and new.dismissed_at is not null then perform pg_advisory_xact_lock(41811); end if; return new; end $$;
      create or replace trigger hold_dismissal after update on issue_thread_interactions for each row execute function hold_dismissal()`));
    const waits = (query: string) => expect.poll(async () => (await db.execute(sql`select 1 from pg_stat_activity where datname = current_database() and wait_event_type = 'Lock'
      and query ilike ${query}`)).length, { timeout: 20_000 }).toBeGreaterThan(0);
    let away!: Promise<unknown>, ended!: Promise<unknown>;
    await db.transaction(async tx => {
      await tx.execute(sql`select pg_advisory_xact_lock(41811)`);
      away = Promise.resolve(c.putAway(card));
      await waits("update%issue_thread_interactions%");
      ended = both.ends("succeeded", 1);
      await waits("select card.id::text as id, card.status%");
    });
    await Promise.all([away, ended]);
    await db.execute(sql`drop trigger hold_dismissal on issue_thread_interactions`);
    await c.look(); await c.look();
    const next = await c.next();
    expect([...next.runs.map(run => run.messages), ...next.waiting]).toEqual([["one", "two"]]);
  }, 60_000);

  it.each(["put away", "answered"])("are kept when they opened a turn together and its question is %s", async then => {
    const c = await chat(), t = await c.turn(await c.comment("one"));
    await t.steer("two");
    await t.ends();
    const both = await c.turn(null, (await c.next()).runs[0]!.id), card = await both.card();
    await both.ends();
    expect(await c.next(), "nothing starts while the question waits").toEqual({ runs: [], waiting: [] });
    await (then === "answered" ? c.answer(card) : c.putAway(card));
    await c.look();
    const next = await c.next();
    expect(next.runs.map(run => [...new Set([...run.messages, ...run.carried])].sort())).toEqual([["one", "two"]]);
    expect(next.waiting).toEqual([]);
  }, 60_000);

  it("come back when the agent hadn't read them before it put its question up", async () => {
    const c = await chat(), t = await c.turn(await c.comment("one"));
    await t.steer("two");
    await t.card(QUESTION, () => t.steer("three"));
    await t.ends();
    const next = await c.next();
    expect(next.runs.map(run => run.messages)).toEqual([["three"]]);
    expect(next.waiting).toEqual([]);
  }, 60_000);

  it("come back when a command of the agent put the question up in the background, and they came in after that", async () => {
    const c = await chat(), t = await c.turn(await c.comment("one"));
    await t.card(QUESTION, undefined, true);
    await t.steer("two");
    // The next command is not the one that asked.
    await db.update(heartbeatRunEvents).set({ createdAt: new Date(Date.now() + 10_000) }).where(eq(heartbeatRunEvents.sourceEventId, await t.event("item.started", "next", "commandExecution")));
    await t.ends();
    const next = await c.next();
    expect(next.runs.map(run => run.messages)).toEqual([["one", "two"]]);
    expect(next.waiting).toEqual([]);
  }, 60_000);

  it("wait on the question that the agent asks anew: four messages and two questions are three turns", async () => {
    const c = await chat(), first = await c.turn(await c.comment("one"));
    await first.steer("two");
    const withdrawn = await first.card();
    await first.ends();
    const second = await c.turn(await c.comment("three"));
    await second.steer("four");
    await second.withdraw(withdrawn);
    const card = await second.card();
    await second.ends();
    expect(await c.next()).toEqual({ runs: [], waiting: [] });
    await c.answer(card);
    const next = await c.next();
    expect(next.runs).toHaveLength(1);
    expect([...new Set([...next.runs[0]!.messages, ...next.runs[0]!.carried])].sort()).toEqual(["four", "one", "three", "two"]);
    expect(next.waiting).toEqual([]);
  }, 60_000);

  it("come back together when the person puts the new question away", async () => {
    const c = await chat(), first = await c.turn(await c.comment("one"));
    await first.steer("two");
    const withdrawn = await first.card();
    await first.ends();
    const second = await c.turn(await c.comment("three"));
    await second.steer("four");
    await second.withdraw(withdrawn);
    const card = await second.card();
    await second.ends();
    await c.putAway(card);
    const next = await c.next();
    expect([...next.runs.map(run => run.messages), ...next.waiting]).toEqual([["one", "two", "three", "four"]]);
  }, 60_000);

  it("stay with a reply that is only being written down when another worker looks at the chat", async () => {
    const c = await chat(), one = await c.comment("one"), t = await c.turn(one);
    const two = await t.steer("two"), card = await t.card();
    await c.answer(card);
    const three = await t.steer("three");
    await t.finishes();
    await c.look();
    // The answer's request alone, which names the message that its question was asked for.
    expect(await c.next()).toEqual({ runs: [], waiting: [["one"]] });
    await t.replies([one.id, two.id, three.id]);
    await t.ends();
    const next = await c.next();
    expect(next.runs.map(run => run.card)).toEqual([card]);
    expect(next.waiting).toEqual([]);
    expect(await t.givenBack()).toEqual([]);
  }, 60_000);

  it.each([["until it ends", "succeeded"], ["until it is ended, when that server is gone", "failed"]] as const)("an answer waits behind the turn that another server works on, %s; its card is about a message that was answered", async (_until, status) => {
    const c = await chat(), one = await c.comment("one"), t = await c.turn(one);
    const card = await t.card();
    await t.replies([one.id]);
    // This process has no such run of its own: another server works on it.
    await c.answer(card);
    expect(await c.next()).toEqual({ runs: [], waiting: [[]] });
    await t.ends(status);
    const next = await c.next();
    expect(next.runs.map(run => run.card)).toEqual([card]);
    expect(next.waiting).toEqual([]);
  }, 60_000);

  it("come back when the last of many questions in a row is put away", async () => {
    const c = await chat(), labels = ["one", "two"];
    let t = await c.turn(await c.comment("one"));
    await t.steer("two");
    let card = await t.card();
    await t.ends();
    for (let n = 0; n < 22; n++) {
      await c.answer(card);
      t = await c.turn(null, (await c.next()).runs[0]!.id);
      labels.push(`later ${n}`);
      await t.steer(labels.at(-1)!);
      card = await t.card();
      await t.ends();
    }
    await c.putAway(card);
    await c.look();
    const next = await c.next();
    expect({ runs: next.runs.map(run => run.messages), waiting: next.waiting }).toEqual({ runs: [labels], waiting: [] });
  }, 120_000);

  it("come back with the later ones when the agent only withdraws its question", async () => {
    const c = await chat(), first = await c.turn(await c.comment("one"));
    await first.steer("two");
    const withdrawn = await first.card();
    await first.ends();
    const second = await c.turn(await c.comment("three"));
    await second.steer("four");
    await second.withdraw(withdrawn);
    expect(await c.next()).toEqual({ runs: [], waiting: [] });
    await second.ends();
    const next = await c.next();
    expect(next.runs.map(run => run.messages)).toEqual([["one", "two", "three", "four"]]);
    expect(next.waiting).toEqual([]);
  }, 60_000);

  it("come back with the answer, in one turn, when the person answered while the turn went on and the turn then fell", async () => {
    const c = await chat(), t = await c.turn(await c.comment("one"));
    await t.steer("two");
    const card = await t.card();
    await c.answer(card);
    await t.steer("three");
    await t.ends("failed");
    const next = await c.next();
    expect(next.runs.map(({ card: asked, messages }) => ({ asked, messages }))).toEqual([{ asked: card, messages: ["one", "two", "three"] }]);
    expect(next.waiting).toEqual([]);
  }, 60_000);

  it("a message that waits only for the reply before it names no recovery", async () => {
    const c = await chat(), t = await c.turn(await c.comment("one"));
    await t.steer("two");
    await t.ends();
    // The turn that answers both is the next one. This message comes while the one before it is still being closed.
    await c.send("Is the north bed in the sun?");
    const [closed] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, t.runId));
    await createHeartbeatRunControl(db, callbacks(db)).resumeRemoteStopComments(closed!);
    expect(await c.waits()).toEqual([expect.objectContaining({ reason: "execution_recovery", message: "Your message is saved. Your agent takes it as soon as the reply before it is finished." })]);
    // A recovery that is open is named.
    expect(unnamedExecutionWait(randomUUID()).message).toBe("Waiting for execution recovery. Your message is saved.");
  }, 60_000);
});

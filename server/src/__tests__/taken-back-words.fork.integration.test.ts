// Fork: a Stop before the first turn gives a person's words back to them. No box may have taken them (another device, the agent's
// page), so the next turn hears them all the same, with a note: in the task's messages and in the account a new conversation gets.
// Words that weren't taken back, or that were asked for again, have none. Real Stop route, queue, admission, Retry and PostgreSQL; both views are read where the next start chooses its
// runtime, before any provider call.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, expect, it } from "vitest";
import { agents, authUsers, companies, companyMemberships, heartbeatRunEvents, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { captureClientQueries, flattenRawPlan } from "./helpers/query-plan.js";
import { takenBackByStop } from "../services/person-stop-result.js";
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";
import { buildExecutionContinuation } from "../services/execution-continuation.js";
import { appendHeartbeatRunEvent } from "../services/heartbeat-run-events.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueService } from "../services/issues.js";
import { recordTaskHistoryRead } from "../services/queued-comment-delivery.js";
import { buildNativeSessionHandoff } from "../services/native-runtime/native-session-handoff.js";
import { requestTaskRetry } from "../services/task-retry.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";
import { readyController } from "./helpers/ready-controller.fork.js";

describeAttentionEmbeddedPostgres("words a person took back with a Stop", () => {
  const h = createAttentionServiceHarness();
  let leave: () => Promise<void>;
  beforeEach(async () => { leave = await readyController(h.db); });
  afterEach(() => leave());
  const april = "Check April.", may = "Check May.", invoices = "And the invoices.";
  const unread = "[Its sender stopped this before it was read. Don't do it unless they ask for it again, and tell them once that it wasn't done.] Check April.";
  const readBefore = "[Its sender stopped this after an earlier turn had read it. It's no longer a request unless they ask for it again.] Check April.";

  it("reads history once for the last three begun turns only; continuations and steering also count on the next two", async () => {
    const { db } = h;
    const { companyId, workerId: agentId } = await h.seedCompany();
    const [task] = await db.insert(issues).values({ companyId, title: "Returned" }).returning();
    const issueId = task!.id, foreign = (await h.seedCompany("ALT")).companyId;
    const ids = { history: randomUUID(), later: randomUUID(), old: randomUUID(), foreign: randomUUID(),
      continued: randomUUID(), noted: randomUUID(), acknowledged: randomUUID(), atStop: randomUUID(), beyond: randomUUID() };
    const at = new Date("2026-01-02T00:00:00Z");
    await db.insert(issueComments).values(Object.values(ids).map(id => ({ companyId, issueId, id, body: april, updatedAt: at })));
    const turn = { companyId, agentId, issueId, createdAt: at, status: "succeeded" };
    // All times tie. The returned receipt is on a success, without a separate stop receipt.
    const [old, first, second, stop, next, last, beyond] = Array.from({ length: 7 }, () => randomUUID()).sort();
    await db.insert(heartbeatRuns).values([
      { ...turn, id: old }, { ...turn, id: first, contextSnapshot: { executionContinuation: { messages: {} } } },
      { ...turn, id: second, resultJson: { queuedSteeringAcknowledgements: [] } },
      { ...turn, id: stop, resultJson: { personStop: { requestedAt: at.toISOString(), returned: [null, "bad", ...Object.values(ids)] },
        queuedSteeringAcknowledgements: { [ids.atStop]: {} } } },
      { ...turn, id: next, contextSnapshot: { executionContinuation: { messages: [null, {}, { id: "bad" }, { id: ids.continued }, { id: ids.noted, body: unread }] } } },
      { ...turn, id: last, resultJson: { queuedSteeringAcknowledgements: { [ids.acknowledged]: {} } } },
      { ...turn, id: beyond, resultJson: { queuedSteeringAcknowledgements: { [ids.beyond]: {} } } },
    ]);
    const history = (runId: string, id: string) => ({ companyId, agentId, runId, eventType: "task_history.read", seq: 1, payload: { comments: { [id]: {} } } });
    await db.insert(heartbeatRunEvents).values([history(first!, ids.history), history(old!, ids.old), history(next!, ids.later),
      { ...history(second!, ids.foreign), companyId: foreign }, { ...history(stop!, ids.atStop), eventType: "other" }]);
    await db.execute(sql`insert into heartbeat_run_events (company_id, agent_id, run_id, event_type, seq)
      select ${companyId}, ${agentId}, ${next}, 'other', n from generate_series(2,1025) n`);
    // Drop only on the disposable embedded instance, never on a caller-provided database.
    if (!process.env.PAPERCLIP_ATTENTION_TEST_DATABASE_URL) await db.execute(sql`drop index if exists heartbeat_runs_company_bound_issue_updated_idx`);
    await db.execute(sql`analyze heartbeat_run_events`);
    const { result, queries } = await captureClientQueries(db, () => takenBackByStop(db, { companyId, issueId }));
    expect(result.size).toBe(Object.keys(ids).length);
    for (const [kind, id] of Object.entries(ids)) {
      expect(result.get(id)! + april, kind).toBe(["history", "continued", "acknowledged"].includes(kind) ? readBefore : unread);
    }
    const read = queries.find(q => q.params.includes("task_history.read"))!;
    const [row] = await db.$client.unsafe(`explain (analyze, format json) ${read.query}`, read.params as never[]);
    const tree = (row!["QUERY PLAN"] as { Plan: Record<string, unknown> }[])[0]!.Plan;
    const events = flattenRawPlan(tree).filter(node => node["Relation Name"] === "heartbeat_run_events");
    expect(events).toHaveLength(1);
    expect(events[0]!["Actual Loops"]).toBe(1);
    expect(Number(events[0]!["Actual Rows"]) + Number(events[0]!["Rows Removed by Filter"] ?? 0)).toBeLessThan(10);
  });

  /** She asks for April and stops the start while it's being prepared. A colleague's message may have come along in it. */
  async function stopped(options: { colleague?: boolean } = {}) {
    const { db } = h;
    const { companyId, workerId: agentId } = await h.seedCompany();
    const her = randomUUID(), colleague = randomUUID();
    for (const id of [her, colleague]) {
      await db.insert(authUsers).values({ id, name: "Member", email: `${id}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: id, status: "active", membershipRole: "owner" });
    }
    await db.update(companies).set({ defaultResponsibleUserId: her }).where(eq(companies.id, companyId));
    await db.update(agents).set({ adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model: "example/model" } }).where(eq(agents.id, agentId));
    const [task] = await db.insert(issues).values({ companyId, title: "Books", description: "Keep the books.", status: "in_progress",
      createdByUserId: her, responsibleUserId: her, assigneeAgentId: agentId }).returning();
    const issueId = task!.id;
    const app = express().use(express.json(), (req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: her, companyIds: [companyId], isInstanceAdmin: true };
      next();
    }).use("/api", agentRoutes(db, {})).use(errorHandler);
    const stop = (id: string) => request(app).post(`/api/heartbeat-runs/${id}/cancel`).send({}).expect(200);

    /** What the start that is being prepared would tell the agent. */
    const views = async (runId: string) => {
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const agentId = run!.agentId;
      const task = await buildExecutionContinuation({ db, companyId, issueId, agentId, runId, context: run!.contextSnapshot!, summary: null, exposeLowTrustRaw: false });
      const account = await buildNativeSessionHandoff({ db, companyId, issueId, agentId, before: new Date() });
      const entries: Array<{ kind: string; body: string }> = account ? JSON.parse(account.split("\n").at(-1)!).entries : [];
      const messages = task.messages.filter(message => message.authorType === "user");
      return { ids: messages.map(message => message.id), told: messages.map(message => message.body), objective: task.objective,
        request: entries.find(entry => entry.kind === "original_request")?.body,
        account: entries.filter(entry => ["original_request", "message"].includes(entry.kind)).map(entry => entry.body).sort() };
    };
    const seen: Array<Awaited<ReturnType<typeof views>>> = [], ready = Promise.withResolvers<string>(), release = Promise.withResolvers<void>();
    let first: string | undefined, before: ((runId: string) => Promise<unknown>) | undefined;
    const heartbeat = heartbeatService(db, { beforeNativeRuntimeSelection: async id => {
      if (!first) { first = id; ready.resolve(id); return release.promise; }
      await before?.(id);
      seen.push(await views(id));
      await stop(id);
    } });
    const settle = async () => { await heartbeat.resumeQueuedRuns(); await heartbeat.drainActiveRunExecutions(); };
    const add = async (body: string, userId = her) => (await issueService(db).addComment(issueId, body, { userId })).id;
    const send = async (ids: string[], userId = her, to: string = agentId) => { await heartbeat.wakeup(to, { source: "automation", triggerDetail: "system",
      reason: ids.length ? "issue_commented" : "issue_assigned", requestedByActorType: "user", requestedByActorId: userId,
      payload: { issueId, ...(ids.length ? { commentId: ids.at(-1), mutation: "comment" } : { mutation: "update" }) },
      contextSnapshot: { issueId, taskId: issueId, ...(ids.length ? { commentId: ids.at(-1), wakeCommentId: ids.at(-1), wakeCommentIds: ids } : {}),
        source: ids.length ? "issue.comment" : "issue.update", wakeReason: ids.length ? "issue_commented" : "issue_assigned" } }); };

    const others = options.colleague ? [await add(invoices, colleague)] : [], aprilId = await add(april);
    try {
      await send([...others, aprilId]);
      await heartbeat.resumeQueuedRuns();
      await Promise.race([ready.promise, heartbeat.drainActiveRunExecutions()]);
      expect(first).toBeTruthy();
      await stop(first!);
    } finally { release.resolve(); await heartbeat.drainActiveRunExecutions(); }
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, first!));
    expect(run!.resultJson?.personStop, "the Stop's receipt names her words and nobody else's").toMatchObject({ returned: [aprilId] });
    /** A run that isn't played, only laid down. With `told`, its turn began, and its saved continuation had this text for April. */
    const laid = async (values: Partial<typeof heartbeatRuns.$inferInsert>, told?: string) => {
      const [other] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, status: "failed", startedAt: new Date(), finishedAt: new Date(),
        contextSnapshot: { issueId, taskId: issueId, ...(told ? { executionContinuation: { messages: [{ id: aprilId, body: told }] } } : {}) }, ...values }).returning();
      if (told) await appendHeartbeatRunEvent(db, { companyId, agentId, runId: other!.id, eventType: "turn.started", payload: {} });
      return other!.id;
    };
    return { db, companyId, agentId, issueId, runId: first!, aprilId, seen, laid,
      write: async (body: string, by: "her" | "colleague" = "her") => {
        const userId = by === "her" ? her : colleague, id = await add(body, userId);
        await send([id], userId); await settle(); return id;
      },
      handOver: async () => {
        const [other] = await db.insert(agents).values({ companyId, name: "Other", role: "engineer", status: "idle", adapterType: "paperclip_runner",
          adapterConfig: { provider: "pi_rpc", model: "example/model" }, runtimeConfig: {}, permissions: {} }).returning();
        await db.update(issues).set({ assigneeAgentId: other!.id }).where(eq(issues.id, issueId));
        await send([], her, other!.id); await settle();
      },
      retry: async (observedRunId = first!) => {
        const receipt = await requestTaskRetry({ db, companyId, issueId, actorId: her, actorSource: "session", observedRunId, idempotencyKey: randomUUID() });
        expect(receipt.accepted).toBe(true);
        await heartbeat.resumeTaskRetry(companyId, receipt.requestId!);
        await settle();
      },
      /** Something that happens before the next start is prepared. */
      meanwhile: (change: (runId: string) => Promise<unknown>) => { before = change; } };
  }

  it.each([false, true])("are told with a note, and everything else as it was (a colleague's message came along: %s)", async colleague => {
    const t = await stopped({ colleague });
    await t.write(may);
    const others = colleague ? [invoices] : [];
    expect(t.seen).toMatchObject([{ told: [...others, unread, may], objective: may, request: colleague ? invoices : unread, account: [...others, may, unread].sort() }]);
  }, 60_000);

  it("are told with the note when somebody else writes next", async () => {
    const t = await stopped(), news = "Any news? Please do what she asked.";
    await t.write(news, "colleague");
    expect(t.seen).toMatchObject([{ told: [unread, news], objective: news, account: [news, unread].sort() }]);
  }, 60_000);

  it("are no request for another agent who gets the task, who asks her instead", async () => {
    const t = await stopped();
    await t.handOver();
    const ask = "No other message asks for anything. Unless the task itself does, ask the sender of the message that was stopped what they want.";
    expect(t.seen).toMatchObject([{ told: [unread.replace("] ", `] [${ask}] `)], objective: ask, account: [unread] }]);
  }, 60_000);

  it("count as new when they are sent again, letter for letter", async () => {
    const t = await stopped();
    const again = await t.write(april);
    expect(t.seen).toMatchObject([{ ids: [t.aprilId, again], told: [unread, april], objective: april, account: [april, unread] }]);
  }, 60_000);

  it.each(["the stopped start", "the server's own repeat of it", "the stopped start, by a database whose clock is behind"])("come back with a Retry of %s, and stay", async source => {
    const t = await stopped();
    if (source.includes("clock")) t.meanwhile(runId => t.db.update(heartbeatRuns).set({ createdAt: new Date(Date.now() - 60_000) }).where(eq(heartbeatRuns.id, runId)));
    const [run] = await t.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, t.runId));
    // The repeat already waited when she pressed Stop.
    await t.retry(source.includes("repeat") ? await t.laid({ status: "cancelled", retryOfRunId: t.runId, createdAt: new Date(run!.createdAt.getTime() + 1), contextSnapshot: run!.contextSnapshot,
      runtimeMode: run!.runtimeMode, errorCode: run!.errorCode, resultJson: sql`${JSON.stringify(run!.resultJson)}::jsonb - 'personStop'` as never }) : undefined);
    t.meanwhile(async () => undefined);
    await t.write(may);
    expect(t.seen).toMatchObject([{ told: [april], objective: april, request: april, account: [april] },
      { told: [april, may], objective: may, request: april, account: [april, may] }]);
  }, 60_000);

  it.each(["no receipt says so", "a Pause of the task gave them back, not a Stop", "she changed the text after the Stop"])("have no note when %s", async reason => {
    const t = await stopped();
    const result = heartbeatRuns.resultJson;
    t.meanwhile(() => reason === "she changed the text after the Stop"
      ? t.db.update(issueComments).set({ updatedAt: new Date() }).where(eq(issueComments.id, t.aprilId))
      : t.db.update(heartbeatRuns).set({ resultJson: reason === "no receipt says so" ? sql`${result} #- '{personStop,returned}'`
        : sql`${result} || ${JSON.stringify({ treeHoldTurnStop: { holdId: randomUUID(), stoppedAt: new Date().toISOString() } })}::jsonb` })
        .where(eq(heartbeatRuns.id, t.runId)));
    await t.write(may);
    expect(t.seen).toMatchObject([{ told: [april, may], objective: may, account: [april, may] }]);
  }, 60_000);

  it.each([["a turn before the Stop had them", april, -60_000, readBefore], ["a turn before the Stop looked them up", "", -60_000, readBefore], ["a turn after it had them, told by an earlier version", april, 0, readBefore],
    ["a turn after it had them with the note", unread, 0, unread]] as const)("say whether they had been read: %s", async (_name, told, age, expected) => {
    const t = await stopped();
    const turn = await t.laid({ createdAt: new Date(Date.now() + age) }, told || unread);
    if (!told) await recordTaskHistoryRead(t.db, { companyId: t.companyId, agentId: t.agentId, runId: turn, comments: [{ id: t.aprilId, updatedAt: new Date() }] });
    await t.write(may);
    expect(t.seen).toMatchObject([{ told: [expected, may], objective: may, account: [may, expected].sort() }]);
  }, 60_000);

  // Nothing shows that a conversation still holds what a cut turn carried (execution-continuation.ts cutInTurn): the Runner's
  // own conversations hear it again, with the note.
  it.each(["ended well", "was cut"])("are told once more, with the note, to a conversation that goes on and had them without it (its last turn %s)", async ended => {
    const t = await stopped(), nativeSessionId = randomUUID(), nativeProviderSessionId = "talk";
    const continuation = (more: object = {}) => buildExecutionContinuation({ db: t.db, companyId: t.companyId, issueId: t.issueId, agentId: t.agentId,
      context: { issueId: t.issueId }, summary: null, exposeLowTrustRaw: false, ...more });
    const [sent] = await t.db.select().from(issueComments).where(eq(issueComments.id, t.aprilId));
    /** The last turn of the conversation, and what the next one adds to it. */
    const next = async (messages: Awaited<ReturnType<typeof continuation>>["messages"]) => {
      const last = await t.laid({ status: ended === "was cut" ? "failed" : "succeeded", runtimeMode: "native", nativeIssueId: t.issueId, nativeSessionId, contextSnapshot: { issueId: t.issueId, executionContinuation: { messages, coverage: { nativeSessionId, providerSessionId: nativeProviderSessionId } } },
        runnerProfileJson: { nativeDeliveredContinuationMessages: { [t.aprilId]: sent!.updatedAt.toISOString() } } }, april);
      const added = (more: object) => continuation({ previousContextRunId: last, ...more }).then(({ resumeDelta }) => resumeDelta!.messages.map(message => message.body));
      return { native: await added({ nativeSessionId, nativeProviderSessionId }), other: await added({}) };
    };
    const noted = [expect.stringMatching(/^\[Its sender stopped this .*Check April\.$/)];
    const { messages } = await continuation();
    expect(await next(messages.map(message => ({ ...message, body: april })))).toEqual({ native: noted, other: noted });
    // A runtime that keeps its conversations itself goes by what was sent.
    expect(await next((await continuation()).messages)).toEqual({ native: ended === "was cut" ? noted : [], other: [] });
  }, 60_000);
});

// Fork: in a chat a person's start falls before its turn, and something else has run there when the person's next start opens. That start brings all of this
// person's messages that no turn has had, in their order. The first part has real PostgreSQL, the product's own preparation of a chat's turn and its planner
// of next starts; the runs before are written as the product saves them. The second part has the real queue, executor and Runner; sandbox and model are stand-ins.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, authUsers, chatCompletionDeliveries, chatTaskHandoffs, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  heartbeatRunEvents, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { uniqueIssuePrefix } from "../../__tests__/helpers/issue-prefix.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { captureTransactionQueries } from "../../__tests__/helpers/query-plan.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider-hq.fork.js";
import { prepareConversationTurn } from "../agent-conversations.js";
import { chatCompletionDeliveryService } from "../chat-completion-delivery.js";
import { heartbeatService } from "../heartbeat.js";
import { broughtToWaitingMessage } from "../heartbeat/restart-interrupted-turn.js";
import { NativeTurnPromptExceedsCommandBoundError } from "./native-turn-budget.js";
import { laterStartHasMessage } from "./unheard-chat-messages.fork.js";
import { issueService } from "../issues.js";

const A = "Check April too.", B = "Count the crates.", C = "Check May as well.";
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("a chat message whose start fell before its turn", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: ReturnType<typeof createDb>;
  let chat: Awaited<ReturnType<typeof open>>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("unheard-chat-messages-");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });
  beforeEach(async () => { chat = await open(); });

  type Run = Partial<typeof heartbeatRuns.$inferInsert> & { says?: string[]; carries?: string[]; context?: Record<string, unknown> };
  // As the product saves a start that fell: once the Runner was chosen for it, and before, while it was set up.
  const native: Run = { status: "failed", errorCode: "native_session_interrupted", error: "runner_remote_provider_archive_extract_failed: 1" };
  const setUp: Run = { status: "failed", runtimeMode: "legacy", errorCode: "setup_failed", error: "No computer was free.",
    resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } };
  const falls = { "with its Runner chosen": native, "as it was set up": setUp };

  async function open(provider = "codex") {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), owner = randomUUID(), ben = randomUUID();
    let clock = Date.now() - 3_600_000;
    const next = () => new Date(clock += 1_000);
    await db.insert(authUsers).values([owner, ben].map(id => ({ id, name: "Person", email: `${id}@example.test`, createdAt: new Date(), updatedAt: new Date() })));
    await db.insert(companies).values({ id: companyId, name: "Chat", issuePrefix: uniqueIssuePrefix("U"), defaultResponsibleUserId: owner });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", status: "active", adapterType: "paperclip_runner", adapterConfig: { provider },
      runtimeConfig: { heartbeat: { wakeOnDemand: true } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Chat", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: owner,
      conversationAgentId: agentId, conversationUserId: owner, conversationState: "active", conversationSessionGeneration: 0 });
    const words = new Map<string, string>();
    const say = async (body: string, who = owner) => {
      const at = next(), [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: who, body, createdAt: at, updatedAt: at }).returning();
      words.set(comment!.id, body);
      return comment!.id;
    };
    /** A run of the chat, later than all before it. By default the chat person's own, with a good turn. */
    const ran = async ({ says = [], carries, context, ...values }: Run) => {
      const id = randomUUID(), at = next(), status = values.status ?? "succeeded", mode = values.runtimeMode ?? "native";
      const [run] = await db.insert(heartbeatRuns).values({ id, companyId, agentId, issueId, runtimeMode: mode, ...(mode === "native" ? { nativeIssueId: issueId } : {}),
        responsibleUserId: owner, createdAt: at, startedAt: at, finishedAt: ["queued", "running", "scheduled_retry"].includes(status) ? null : at, ...values, status,
        resultJson: values.resultJson ?? (status === "succeeded" ? { firstTurnDispatchCommitted: true } : null),
        contextSnapshot: { issueId, wakeReason: "issue_commented", conversationSessionGeneration: 0,
          ...(says.length ? { wakeCommentIds: says, wakeCommentId: says.at(-1) } : {}), ...(carries ? { carriedQuestionCommentIds: carries } : {}), ...context } }).returning();
      return run!;
    };
    const reports = (values: Run = {}) => ran({ ...values, context: { wakeReason: "chat_task_completed", chatCompletionDeliveryIds: [randomUUID()], ...values.context } });
    /** The run opens its turn. Which words it is asked for, in their order. */
    const opens = async (run: typeof heartbeatRuns.$inferSelect, on = db) => {
      await db.update(issues).set({ executionRunId: run.id }).where(eq(issues.id, issueId));
      const context: Record<string, unknown> = (await prepareConversationTurn(on, run)).context;
      const [saved] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id));
      expect(saved!.contextSnapshot!.wakeCommentIds).toEqual(context.wakeCommentIds);
      return { context, asked: ((context.wakeCommentIds ?? []) as string[]).map(id => words.get(id) ?? id) };
    };
    const starts = async (body: string) => { const id = await say(body); return { id, ...await opens(await ran({ status: "running", says: [id] })) }; };
    await ran({ says: [await say("Check March.")] });
    return { companyId, agentId, issueId, owner, ben, say, ran, reports, opens, starts };
  }

  const between = {
    "a report came in": () => chat.reports(),
    "a report fell": () => chat.reports(native),
    "somebody else was answered": async () => chat.ran({ responsibleUserId: chat.ben, says: [await chat.say(B, chat.ben)] }),
    "somebody else's start fell too": async () => chat.ran({ ...native, responsibleUserId: chat.ben, says: [await chat.say(B, chat.ben)] }),
  };
  for (const [when, fell] of Object.entries(falls)) for (const [what, happens] of Object.entries(between))
    it(`comes with the person's next one when its start fell ${when} and ${what}`, async () => {
      const a = await chat.say(A);
      await chat.ran({ ...fell, says: [a] });
      await happens();
      const { id, context, asked } = await chat.starts(C);
      expect(asked).toEqual([A, C]);
      // What the agent may do is read from the person's last message, and that is still this one.
      expect(context).toMatchObject({ wakeCommentId: id, commentId: id, carriedQuestionCommentIds: [a] });
    });

  it("comes with the message that waited behind it when its start fell as it was set up", async () => {
    await chat.ran({ ...setUp, says: [await chat.say(A)] });
    expect((await chat.starts(C)).asked).toEqual([A, C]);
  });

  it("still reaches the next waiting and opening message after a full page of other starts", async () => {
    const a = await chat.say(A);
    await chat.ran({ ...setUp, says: [a], runnerProfileJson: { adapterDispatch: { adapterType: "paperclip_runner" } } });
    for (let n = 0; n < 32; n++) await chat.reports();
    const c = await chat.say(C);
    expect.soft(await broughtToWaitingMessage(db, { companyId: chat.companyId, issueId: chat.issueId,
      agentId: chat.agentId, userId: chat.owner, commentId: c })).toEqual([a]);
    expect((await chat.opens(await chat.ran({ status: "running", says: [c] }))).asked).toEqual([A, C]);
  });

  it("does not use another company's chat to suppress a retry", async () => {
    const other = await open(), a = await chat.say(A);
    const fell = await chat.ran({ ...setUp, says: [a] });
    await chat.ran({ status: "running", says: [a, await chat.say(C)], carries: [a] });
    expect(await laterStartHasMessage(db, fell, chat.issueId)).toBe(true);
    // Exercise a mismatched issue reference in disposable data, keeping both runs in the original company.
    await db.update(issues).set({ companyId: other.companyId }).where(eq(issues.id, chat.issueId));
    expect(await laterStartHasMessage(db, fell, chat.issueId)).toBe(false);
  });

  it("comes in its order with others whose starts fell", async () => {
    await chat.ran({ ...setUp, says: [await chat.say(A)] });
    await chat.reports();
    await chat.ran({ ...native, says: [await chat.say(B)] });
    await chat.reports();
    expect((await chat.starts(C)).asked).toEqual([A, B, C]);
    // Opened again after a restart of the server, the same start asks for the same.
    const [again] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, chat.issueId)).then(rows => rows.filter(run => run.status === "running"));
    expect((await chat.opens(again!)).asked).toEqual([A, B, C]);
  });

  it("comes with the next one when the server withdrew its own next start before that began", async () => {
    const a = await chat.say(A), fell = await chat.ran({ ...native, says: [a] });
    await chat.ran({ status: "cancelled", startedAt: null, errorCode: "budget_blocked", retryOfRunId: fell.id, says: [a], context: { wakeReason: "transient_failure_retry" } });
    expect((await chat.starts(C)).asked).toEqual([A, C]);
  });

  it("still comes along when five starts failed unpacking the Runner, before using any message", async () => {
    const ids = [await chat.say(A)];
    await chat.ran({ ...native, says: ids });
    for (const n of [1, 2, 3, 4]) { ids.push(await chat.say(`More ${n}.`)); await chat.ran({ ...native, says: [...ids] }); }
    await chat.reports();
    expect((await chat.starts(C)).asked).toEqual([A, "More 1.", "More 2.", "More 3.", "More 4.", C]);
  });

  it("charges five explicit newest-message refusals only to the message that was too large", async () => {
    const text = "a".repeat(600_000);
    const b = await chat.say(B), a = await chat.say(text);
    const refusal = new NativeTurnPromptExceedsCommandBoundError({ kind: "newest_message", bytes: text.length, remedies: ["edit_message"] });
    for (let n = 0; n < 5; n++) {
      await chat.ran({ status: "failed", says: [b, a], carries: [b], errorCode: refusal.code, error: refusal.message,
        resultJson: { nativeTurnPromptRefusalCause: refusal.promptCause } });
    }
    const c = await chat.say(C);
    expect(await broughtToWaitingMessage(db, { companyId: chat.companyId, issueId: chat.issueId, agentId: chat.agentId,
      userId: chat.owner, commentId: c })).toEqual([b]);
    expect((await chat.opens(await chat.ran({ status: "running", says: [c] }))).asked).toEqual([B, C]);
  });

  it.each(["system", "user", "pause"])("distinguishes a resource wait from a Stop or hold: %s", async who => {
    const a = await chat.say(A);
    await chat.ran({ ...setUp, says: [a] });
    await chat.ran({ status: "cancelled", runtimeMode: "legacy", says: [a], errorCode: "workspace_busy",
      resultJson: { executionRecovery: { kind: "workspace_wait", providerWorkStarted: false },
        cancellation: { initiator: { type: who === "user" ? "user" : "system" }, expected: true, source: "control_plane",
          reason: "Waiting for workspace", recordedAt: new Date().toISOString() },
        ...(who === "pause" ? { treeHoldSuppression: { holdId: randomUUID() } } : {}) } });
    expect((await chat.starts(C)).asked).toEqual(who === "system" ? [A, C] : [C]);
  });

  const alone: Record<string, (a: string) => Promise<unknown>> = {
    "the person stopped that start": a => chat.ran({ ...native, says: [a], resultJson: { personStop: { userId: chat.owner, returned: [a] } } }),
    "it was deleted": async a => { await chat.ran({ ...native, says: [a] }); await db.update(issueComments).set({ deletedAt: new Date() }).where(eq(issueComments.id, a)); },
    "a new conversation began": async a => {
      await chat.ran({ ...native, says: [a] });
      await db.update(issues).set({ conversationSessionGeneration: 0, conversationBoundaryCommentId: await chat.say("/new") }).where(eq(issues.id, chat.issueId));
    },
    "its turn had begun and was cut": async a => {
      const cut = await chat.ran({ ...native, says: [a], resultJson: { firstTurnDispatchCommitted: true } });
      await db.insert(heartbeatRunEvents).values({ companyId: chat.companyId, agentId: chat.agentId, runId: cut.id, seq: 1, eventType: "turn.started", payload: {} });
    },
    "nobody knows whether its turn began": a => chat.ran({ ...native, error: "runner_remote_process_identity_unavailable", says: [a] }),
    "a later start took it along and was cut in its turn": async a => {
      await chat.ran({ ...native, says: [a] });
      await chat.ran({ ...native, resultJson: { firstTurnDispatchCommitted: true }, says: [a, await chat.say(B)], carries: [a] });
    },
    "a Retry answered it": async a => {
      const fell = await chat.ran({ ...native, says: [a] });
      await chat.ran({ retryOfRunId: fell.id, says: [a], context: { wakeReason: "task_retry" } });
    },
    "the server's own next start for it is planned": async a => {
      const fell = await chat.ran({ ...setUp, says: [a] });
      await chat.ran({ status: "scheduled_retry", startedAt: null, retryOfRunId: fell.id, says: [a], context: { wakeReason: "transient_failure_retry" } });
    },
    "it waits on a request of its own": async a => {
      await chat.ran({ ...native, says: [a] });
      await db.insert(agentWakeupRequests).values({ companyId: chat.companyId, agentId: chat.agentId, source: "issue", reason: "issue_commented", status: "deferred_issue_execution",
        requestedByActorType: "user", requestedByActorId: chat.owner, payload: { issueId: chat.issueId, commentId: a, _paperclipWakeContext: { issueId: chat.issueId, wakeCommentId: a, wakeCommentIds: [a] } } });
    },
  };
  it.each(Object.keys(alone))("stays out of the next one when %s", async why => {
    await alone[why]!(await chat.say(A));
    await chat.reports();
    expect((await chat.starts(C)).asked).toEqual([C]);
  });

  it("goes into nobody else's turn, and nobody else's words go into this person's", async () => {
    await chat.ran({ ...native, says: [await chat.say(A)] });
    await chat.ran({ ...native, responsibleUserId: chat.ben, says: [await chat.say(B, chat.ben)] });
    const other = await chat.say("Mind the gap.", chat.ben);
    expect((await chat.opens(await chat.ran({ status: "running", responsibleUserId: chat.ben, says: [other] }))).asked).toEqual(["Mind the gap."]);
    // Also not when the run works for the chat's person and was woken by somebody else's words, or by a report.
    expect((await chat.opens(await chat.ran({ status: "running", says: [other] }))).asked).toEqual(["Mind the gap."]);
    expect((await chat.opens(await chat.reports({ status: "running" }))).asked).toEqual([]);
  });

  // The server plans its own next start for the fallen one a moment after it fell. The person's next message can come between.
  const plan = (id: string) => heartbeatService(db).scheduleBoundedRetry(id, { now: new Date(), random: () => 0 });
  it("is not planned again by the server when a later start has it", async () => {
    const a = await chat.say(A), fell = await chat.ran({ ...setUp, errorCode: "adapter_failed", says: [a] }), c = await chat.say(C);
    await chat.ran({ status: "running", says: [a, c], carries: [a] });
    expect(await plan(fell.id)).toMatchObject({ outcome: "not_scheduled", errorCode: "issue_execution_lock_changed" });
  });
  it("retires a planned retry if the carrier's turn began and was cut", async () => {
    const a = await chat.say(A), fell = await chat.ran({ ...setUp, errorCode: "adapter_failed", says: [a] });
    const planned = await plan(fell.id);
    if (planned.outcome !== "scheduled") throw new Error("Expected a planned retry");
    const carrier = await chat.ran({ status: "cancelled", says: [a, await chat.say(C)], carries: [a],
      resultJson: { firstTurnDispatchCommitted: true } });
    await db.insert(heartbeatRunEvents).values({ companyId: chat.companyId, agentId: chat.agentId,
      runId: carrier.id, seq: 1, eventType: "turn.started" });
    await heartbeatService(db).promoteDueScheduledRetries(new Date(Date.now() + 3_600_000));
    const [retry] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, planned.run.id));
    expect(retry).toMatchObject({ status: "cancelled", errorCode: "issue_execution_lock_changed", startedAt: null });
  });

  it.each([1, 2, 3, 4, 5])("is asked for once when the server's plan and the person's next start come at the same time (%i)", async () => {
    const a = await chat.say(A), fell = await chat.ran({ ...setUp, errorCode: "adapter_failed", says: [a] }), c = await chat.say(C);
    const later = await chat.ran({ status: "running", says: [c] });
    await db.update(issues).set({ executionRunId: later.id }).where(eq(issues.id, chat.issueId));
    const [planned, opened] = await Promise.all([plan(fell.id), prepareConversationTurn(db, later)]);
    expect([planned.outcome === "scheduled", ((opened.context as Record<string, unknown>).wakeCommentIds as string[]).includes(a)].filter(Boolean)).toHaveLength(1);
  });

  it("costs a long chat at most four questions more when something fell than when nothing did", async () => {
    await db.$client`insert into issue_comments (company_id, issue_id, author_type, author_user_id, body, created_at, updated_at)
      select ${chat.companyId}::uuid, ${chat.issueId}::uuid, 'user', ${chat.owner}, 'Earlier ' || n, now() - interval '2 days' + n * interval '1 second', now() - interval '2 days' from generate_series(1, 2000) n`;
    await db.$client`insert into heartbeat_runs (company_id, agent_id, issue_id, native_issue_id, runtime_mode, status, responsible_user_id, created_at, started_at, finished_at, context_snapshot)
      select ${chat.companyId}::uuid, ${chat.agentId}::uuid, ${chat.issueId}::uuid, ${chat.issueId}::uuid, 'native', 'succeeded', ${chat.owner}, saved.at, saved.at, saved.at,
        jsonb_build_object('issueId', ${chat.issueId}::text, 'wakeReason', 'chat_task_completed', 'paperclipTaskMarkdown', (select string_agg(md5(random()::text || k), '') from generate_series(1, 6000) k))
      from generate_series(1, 500) n, lateral (select now() - interval '1 day' + n * interval '1 second' as at) saved`;
    // Neither of these is there on every server.
    await db.$client`drop index if exists heartbeat_runs_company_agent_created_id_idx`;
    await db.$client`drop index if exists heartbeat_runs_company_bound_issue_updated_idx`;
    await db.$client`analyze`;
    const measure = async (body: string) => {
      const run = await chat.ran({ status: "running", says: [await chat.say(body)] }), started = performance.now();
      const { queries, result } = await captureTransactionQueries(db, on => chat.opens(run, on));
      process.stdout.write(`UNHEARD-COST ${JSON.stringify({ body, ms: Math.round(performance.now() - started), questions: queries.length })}\n`);
      await db.update(heartbeatRuns).set({ status: "succeeded", resultJson: { firstTurnDispatchCommitted: true } }).where(eq(heartbeatRuns.id, run.id));
      return { asked: result.asked, questions: queries.length };
    };
    const quiet = await measure(B);
    await chat.ran({ ...native, says: [await chat.say(A)] });
    for (let n = 0; n < 30; n++) await chat.reports({ context: { paperclipTaskMarkdown: "x".repeat(200_000) } });
    const busy = await measure(C);
    expect(busy.asked).toEqual([A, C]);
    expect(busy.questions - quiet.questions).toBeLessThanOrEqual(4);
  }, 120_000);
});

describeEmbeddedPostgres("a chat message whose start fell, through the whole server", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  beforeEach(async () => { if (boxSupported) t = await refusingSandboxTask(fixture); });
  afterEach(async () => { await t?.close(); });

  boxIt.each(["a report", "somebody else's message"] as const)("is heard once, with the next one, when %s came between", async what => {
    await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active" }).where(eq(issues.id, t.issueId));
    const say = (body: string) => t.say(body, { conversationSessionGeneration: 0 }), last = async () => (await t.drain()).at(-1)!;
    await say("Check March.");
    expect((await last()).status).toBe("succeeded");
    await t.upgradePack();
    let failures = 0;
    t.provider.refusePack = phase => phase === "extract" && failures < 1 && ++failures > 0 && 1;
    await say(A);
    expect((await last()).error).toContain("runner_remote_provider_archive_extract_failed");
    if (what === "a report") {
      const taskId = randomUUID();
      await t.db.insert(issues).values({ id: taskId, companyId: t.companyId, title: "Count the ledgers", status: "in_progress", responsibleUserId: t.owner, createdByAgentId: t.agentId });
      await t.db.insert(chatTaskHandoffs).values({ companyId: t.companyId, taskId, conversationId: t.issueId, agentId: t.agentId, sessionGeneration: 0 });
      await issueService(t.db).update(taskId, { status: "done" });
      const [due] = await t.db.select().from(chatCompletionDeliveries).where(eq(chatCompletionDeliveries.taskId, taskId));
      await chatCompletionDeliveryService(t.db, { wakeup: t.heartbeat.wakeup as never }).deliver(due!.id);
      expect((await last()).contextSnapshot).toMatchObject({ wakeReason: "chat_task_completed" });
    } else {
      const ben = randomUUID();
      await t.db.insert(authUsers).values({ id: ben, name: "Ben", email: `${ben}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
      await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: ben, principalType: "user", status: "active", membershipRole: "owner" });
      const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: ben, body: B }).returning();
      await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: ben,
        payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" }, contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id,
          source: "issue.comment", wakeReason: "issue_commented", conversationSessionGeneration: 0 } });
      expect((await last()).responsibleUserId).toBe(ben);
    }
    expect(await t.heard(A)).toBe(0);
    await say(C);
    const answer = await last();
    expect(answer.status, answer.error ?? "the next start").toBe("succeeded");
    await say("Thanks.");
    await last();
    expect([await t.heard(A), await t.heard(C)]).toEqual([1, 1]);
    const turn = (await t.turns()).find(({ text }) => text!.includes(C))!.text!;
    expect(turn.indexOf(A)).toBeGreaterThan(-1);
    expect(turn.indexOf(A)).toBeLessThan(turn.indexOf(C));
  }, 240_000);
});

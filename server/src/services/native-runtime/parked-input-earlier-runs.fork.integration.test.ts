import { createHash, randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRunEvents, heartbeatRuns,
  issueComments, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { uniqueIssuePrefix } from "../../__tests__/helpers/issue-prefix.js";
import { captureTransactionQueries, type CapturedQuery } from "../../__tests__/helpers/query-plan.js";
import { queuedCommentIdsFromWakePayload } from "../issue-queued-comment-queue.js";
import { requeueNativePreDispatchInput } from "./native-predispatch-input.js";
import { claimFirstTurnQueuedInput, firstTurnClaimedCommentIds } from "./first-turn-queued-input.js";

// Fork: a run that failed before its turn leaves its message parked. When a later run ends, the server asks which runs took
// the message, with the task's row locked. It read the saved context of every run the task ever had. A run that ended before
// the message was written cannot have taken it, but its end is another server's clock. So the runs that ended more than two
// hours before the message stay closed, and the answers must stay what they were.
const support = await getEmbeddedPostgresTestSupport();
const EARLIER_RUNS = 30, CONTEXT_BYTES = 256_000;
const SECOND = 1_000, MINUTE = 60 * SECOND, HOUR = 60 * MINUTE;

describe.skipIf(!support.supported)("settling a parked message on a task with many earlier runs (fork)", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-parked-input-");
    db = createDb(database.connectionString, { maxConnections: 1, idleTimeoutSeconds: 0, maxLifetimeSeconds: 0 });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });

  type Task = Awaited<ReturnType<typeof seedTask>>;
  async function seedTask(options: { chat?: boolean } = {}) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Person", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Parked input", issuePrefix: uniqueIssuePrefix("K") });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc" } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Long task", status: "in_progress", assigneeAgentId: agentId,
      ...(options.chat ? { conversationAgentId: agentId, conversationUserId: userId, conversationState: "active" as const, conversationSessionGeneration: 1 } : {}) });
    return { companyId, agentId, issueId, userId, generation: options.chat ? { conversationSessionGeneration: 1 } : {} };
  }

  const settle = (task: Task, runId: string, on = db) => requeueNativePreDispatchInput(on, { id: runId, companyId: task.companyId });

  /** The person's messages, and a run of the product's own that failed before its turn and so parked them. */
  async function park(task: Task, writtenAt: number[]) {
    const messages = await db.insert(issueComments).values(writtenAt.map((at, index) => ({ companyId: task.companyId, issueId: task.issueId, authorType: "user" as const,
      authorUserId: task.userId, body: `Message ${index + 1}`, createdAt: new Date(at), updatedAt: new Date(at) }))).returning();
    const failed = randomUUID(), ids = messages.map(message => message.id);
    await db.insert(heartbeatRuns).values({ id: failed, companyId: task.companyId, agentId: task.agentId, nativeIssueId: task.issueId, runtimeMode: "native",
      status: "failed", responsibleUserId: task.userId, finishedAt: new Date(writtenAt[0]! + SECOND), errorCode: "setup_failed",
      contextSnapshot: { issueId: task.issueId, ...task.generation, wakeReason: "issue_commented", wakeCommentId: ids[0], wakeCommentIds: ids },
      resultJson: { nativePreDispatchFailure: { version: 1, providerWorkStarted: false } } });
    await settle(task, failed);
    const receipt = () => db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, task.companyId),
      eq(agentWakeupRequests.idempotencyKey, `continuous-unanswered:${failed}`))).then(rows => rows[0]!);
    const parked = await receipt();
    expect(parked).toMatchObject({ status: "deferred_issue_execution", runId: null });
    expect(queuedCommentIdsFromWakePayload(parked.payload).sort()).toEqual([...ids].sort());
    return { messages, receipt, failed };
  }

  type Taken = { messages?: string[]; claimedAt?: number; accepted?: boolean; status?: string; generation?: number };
  /** A run of the task that ended, with the receipt of the messages that joined its first turn. */
  async function endedRun(task: Task, startedAt: number, finishedAt: number, taken: Taken = {}) {
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId: task.companyId, agentId: task.agentId, nativeIssueId: task.issueId, runtimeMode: "native",
      status: taken.status ?? "succeeded", responsibleUserId: task.userId, startedAt: new Date(startedAt), finishedAt: new Date(finishedAt),
      contextSnapshot: { issueId: task.issueId, wakeReason: "issue_commented", ...task.generation,
        ...(taken.generation === undefined ? {} : { conversationSessionGeneration: taken.generation }),
        firstTurnQueuedInput: { schema: "paperclip.first-turn-queued-input.v1", runId, wakeupRequestIds: [], commentIds: taken.messages ?? [],
          claimedAt: new Date(taken.claimedAt ?? startedAt + SECOND).toISOString() } } });
    if (taken.accepted !== false) await event(task, runId, 1, "turn.accepted", {});
    return runId;
  }
  const event = (task: Task, runId: string, seq: number, eventType: string, payload: Record<string, unknown>, createdAt = new Date()) =>
    db.insert(heartbeatRunEvents).values({ companyId: task.companyId, agentId: task.agentId, runId, seq, eventType, payload, createdAt, sourceEventId: `${eventType}-${seq}` });

  /** Pages of the run table, cached or not, that these statements touch: a saved context fills many, a row or an index few. */
  async function pagesRead(queries: CapturedQuery[]) {
    let pages = 0;
    for (const { query, params } of queries) {
      if (!/^\s*select\b/i.test(query) || !query.includes('"heartbeat_runs"') || / for (?:no key )?update/i.test(query)) continue;
      const [row] = await db.$client.unsafe(`EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ${query}`, params as never[]);
      const { Plan: plan } = (row!["QUERY PLAN"] as Array<{ Plan: Record<string, unknown> }>)[0]!;
      pages += Number(plan["Shared Hit Blocks"] ?? 0) + Number(plan["Shared Read Blocks"] ?? 0);
    }
    return pages;
  }

  /** What one settlement reads and how long it holds the task, with this many earlier runs, the last of which ended this
   * long before the message was written. */
  async function measure(earlierRuns: number, endedBefore = 2 * HOUR + MINUTE, every = 10 * MINUTE) {
    const task = await seedTask(), now = Date.now() - 10 * MINUTE;
    const { messages: [message], receipt } = await park(task, [now]);
    await db.$client`insert into heartbeat_runs (id, company_id, agent_id, native_issue_id, runtime_mode, status, responsible_user_id, created_at, started_at, finished_at, context_snapshot)
      select gen_random_uuid(), ${task.companyId}::uuid, ${task.agentId}::uuid, ${task.issueId}::uuid, 'native', 'succeeded', ${task.userId},
        ended.at - interval '8 minutes', ended.at - interval '8 minutes', ended.at, saved.context
      from generate_series(1, ${earlierRuns}::int) n,
        lateral (select ${new Date(now - endedBefore).toISOString()}::timestamptz - (n - 1) * ${every}::int * interval '1 millisecond' as at) ended,
        (select jsonb_build_object('issueId', ${task.issueId}::text, 'wakeReason', 'issue_commented', 'paperclipTaskMarkdown',
          (select string_agg(md5(random()::text), '') from generate_series(1, ${Math.ceil(CONTEXT_BYTES / 32)}::int))) as context offset 0) saved`;
    const runId = await endedRun(task, now + MINUTE, now + 2 * MINUTE, { messages: [message!.id] });
    await db.$client.unsafe("VACUUM ANALYZE heartbeat_runs");
    const [size] = await db.$client<{ pages: number }[]>`select coalesce(max(pg_column_size(context_snapshot)), 0)::int / 8192 as pages from heartbeat_runs
      where company_id = ${task.companyId}`;
    const started = performance.now();
    const { queries } = await captureTransactionQueries(db, wrapped => settle(task, runId, wrapped));
    const ms = Math.round(performance.now() - started);
    expect(await receipt()).toMatchObject({ status: "coalesced", runId });
    return { ms, pages: await pagesRead(queries), pagesPerContext: size!.pages };
  }

  it("opens no saved context of a run that ended more than two hours before the message was written", async () => {
    const alone = await measure(0), long = await measure(EARLIER_RUNS);
    process.stderr.write(`[parked message] no earlier run: ${JSON.stringify(alone)}; ${EARLIER_RUNS} earlier runs of ${CONTEXT_BYTES} bytes: ${JSON.stringify(long)}\n`);
    expect(long.pagesPerContext, "each saved context fills many pages").toBeGreaterThan(20);
    // Less than one context more, in all the reads of the run table together.
    expect(long.pages - alone.pages).toBeLessThan(long.pagesPerContext);
  }, 266_000);

  it("asks no further when no run ended since two hours before the message", async () => {
    const task = await seedTask(), now = Date.now() - 10 * MINUTE, { receipt } = await park(task, [now]);
    // The run that parked the message ended after it, unless its server's clock was far behind.
    await db.update(heartbeatRuns).set({ finishedAt: new Date(now - 3 * HOUR) }).where(eq(heartbeatRuns.companyId, task.companyId));
    const runId = await endedRun(task, now - 4 * HOUR, now - 3 * HOUR);
    const { queries } = await captureTransactionQueries(db, wrapped => settle(task, runId, wrapped));
    expect(queries.filter(({ query }) => query.includes('"heartbeat_run_events"'))).toEqual([]);
    expect((await receipt()).status).toBe("deferred_issue_execution");
  });

  // An agent that works on many tasks ends thousands of runs while one message stays parked. PostgreSQL takes at most
  // 65,534 parameters in one statement: with one for each run, the settlement would fail then, at every try.
  it("settles a message beside 66,000 ended runs of the agent's other tasks, and names none of them", async () => {
    const task = await seedTask(), now = Date.now() - 10 * MINUTE, { messages: [message], receipt } = await park(task, [now]);
    const [other] = await db.insert(issues).values({ companyId: task.companyId, title: "Another task", status: "in_progress", assigneeAgentId: task.agentId }).returning();
    await db.$client`insert into heartbeat_runs (company_id, agent_id, native_issue_id, runtime_mode, status, responsible_user_id, started_at, finished_at, context_snapshot)
      select ${task.companyId}::uuid, ${task.agentId}::uuid, case when n % 2 = 0 then ${other!.id}::uuid end, case when n % 2 = 0 then 'native' else 'legacy' end, 'succeeded', ${task.userId},
        ${new Date(now + MINUTE).toISOString()}::timestamptz, ${new Date(now + 2 * MINUTE).toISOString()}::timestamptz, jsonb_build_object('issueId', ${other!.id}::text)
      from generate_series(1, 66000) n`;
    const runId = await endedRun(task, now + MINUTE, now + 2 * MINUTE, { messages: [message!.id] });
    const { queries } = await captureTransactionQueries(db, wrapped => settle(task, runId, wrapped));
    expect(await receipt()).toMatchObject({ status: "coalesced", runId });
    const others = new Set((await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.issueId, other!.id))).map(row => row.id));
    expect(others.size).toBe(66_000);
    expect(queries.flatMap(({ params }) => params.flat()).filter(param => others.has(String(param)))).toEqual([]);
  }, 120_000);

  it("asks with the same statements, whatever the number of the task's own runs", async () => {
    const asked = async (runs: number) => {
      const task = await seedTask(), { messages: [message] } = await park(task, [at]);
      for (let index = 1; index < runs; index += 1) await endedRun(task, at + MINUTE, at + 2 * MINUTE);
      const runId = await endedRun(task, at + MINUTE, at + 5 * MINUTE, { messages: [message!.id] });
      return (await captureTransactionQueries(db, wrapped => settle(task, runId, wrapped))).queries.map(({ query }) => query);
    };
    expect(await asked(4)).toEqual(await asked(1));
  });

  it("still counts a run whose only word of its task is in its saved context", async () => {
    const task = await seedTask(), { messages: [message], receipt } = await park(task, [at]);
    const taker = await endedRun(task, at + MINUTE, at + 2 * MINUTE, { messages: [message!.id] });
    await db.update(heartbeatRuns).set({ nativeIssueId: null, issueId: null }).where(eq(heartbeatRuns.id, taker));
    expect(await db.select({ native: heartbeatRuns.nativeIssueId, issue: heartbeatRuns.issueId }).from(heartbeatRuns).where(eq(heartbeatRuns.id, taker)))
      .toEqual([{ native: null, issue: null }]);
    await settle(task, await endedRun(task, at + 3 * MINUTE, at + 5 * MINUTE));
    expect(await receipt()).toMatchObject({ status: "coalesced", runId: taker });
  });

  /** `at` is when the message was written. The name says what happened; the answer is whether its receipt is settled. */
  const at = Date.parse("2026-01-05T08:00:00.000Z");
  it.each<[string, boolean, (task: Task, id: string) => Promise<string>]>([
    ["taken in the first turn of a later run", true, (task, id) => endedRun(task, at + MINUTE, at + 5 * MINUTE, { messages: [id] })],
    ["taken by a run that began before the message and ended after it", true,
      (task, id) => endedRun(task, at - 5 * MINUTE, at + 5 * MINUTE, { messages: [id], claimedAt: at + SECOND })],
    ["taken by a run that ended 30 s before the message by its own server's clock", true,
      (task, id) => endedRun(task, at - 5 * MINUTE, at - 30 * SECOND, { messages: [id], claimedAt: at + SECOND })],
    ["taken by a run whose saved end lies 2 hours less 1 s before the message", true,
      (task, id) => endedRun(task, at - 3 * HOUR, at - 2 * HOUR + SECOND, { messages: [id], claimedAt: at + SECOND })],
    ["edited after the run had taken it", false, async (task, id) => {
      const runId = await endedRun(task, at + MINUTE, at + 5 * MINUTE, { messages: [id] });
      await db.update(issueComments).set({ body: "Message 1, corrected", updatedAt: new Date(at + 3 * MINUTE) }).where(eq(issueComments.id, id));
      return runId;
    }],
    ["given to a run that failed before its provider accepted the turn", false,
      (task, id) => endedRun(task, at + MINUTE, at + 5 * MINUTE, { messages: [id], accepted: false, status: "failed" })],
    ["read in the task's history and cited in the run's result", true, async (task, id) => {
      const runId = await endedRun(task, at - MINUTE, at + 5 * MINUTE);
      await event(task, runId, 2, "task_history.read", { comments: { [id]: new Date(at).toISOString() } });
      await event(task, runId, 3, "run.result.accepted", { prpEvent: { payload: { result: { evidence: [{ ref: `comment:${id}` }] } } } });
      return runId;
    }],
    ["read in the task's history and not cited", false, async (task, id) => {
      const runId = await endedRun(task, at - MINUTE, at + 5 * MINUTE);
      await event(task, runId, 2, "task_history.read", { comments: { [id]: new Date(at).toISOString() } });
      return runId;
    }],
    ["steered into a run", true, (task, id) => steered(task, id, "turn-1")],
    ["steered into another turn than the one it was sent for", false, (task, id) => steered(task, id, "turn-2")],
  ])("answers as before for a message %s", async (_name, settled, run) => {
    const task = await seedTask(), { messages: [message], receipt } = await park(task, [at]);
    const runId = await run(task, message!.id);
    await settle(task, runId);
    expect(await receipt()).toMatchObject(settled ? { status: "coalesced", runId } : { status: "deferred_issue_execution", runId: null });
  });

  it.each([true, false])("a retry seals only parked text present in both openings, without appending it again (accepted: %s)", async accepted => {
    const task = await seedTask();
    const { messages, receipt, failed } = await park(task, [at, at + 1, at + 2]);
    const [whole, clipped, edited] = messages.map(message => message.id) as [string, string, string];
    const revisions = Object.fromEntries(messages.map(message => [message.id, message.updatedAt.toISOString()]));
    await db.update(issueComments).set({ body: "Correction", updatedAt: new Date(at + MINUTE) }).where(eq(issueComments.id, edited));
    const runId = randomUUID(), binding = { companyId: task.companyId, agentId: task.agentId, issueId: task.issueId, runId };
    await db.insert(heartbeatRuns).values({ id: runId, companyId: task.companyId, agentId: task.agentId, nativeIssueId: task.issueId,
      status: "running", runtimeMode: "native", responsibleUserId: task.userId, startedAt: new Date(), retryOfRunId: failed,
      contextSnapshot: { issueId: task.issueId }, runnerProfileJson: { nativeExecutionInput: { binding },
        nativeDeliveredContinuationMessages: revisions, nativeBootstrapDeliveredContinuationMessages: { [whole]: revisions[whole], [edited]: revisions[edited] } } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, task.issueId));
    expect(await claimFirstTurnQueuedInput(db, binding)).toBeNull();
    expect(await claimFirstTurnQueuedInput(db, binding)).toBeNull(); // replay before acceptance
    const [retry] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    expect.soft([...firstTurnClaimedCommentIds(retry)]).toEqual([whole]);
    if (accepted) await event(task, runId, 1, "turn.started", {});
    await db.update(heartbeatRuns).set({ status: accepted ? "succeeded" : "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    await settle(task, runId);
    expect(queuedCommentIdsFromWakePayload((await receipt()).payload)).toEqual(accepted ? [clipped, edited] : [whole, clipped, edited]);
  });

  /** The message was sent into a running turn: its receipt holds the send, the run's events what the provider took. */
  async function steered(task: Task, id: string, turnId: string) {
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, task.companyId));
    await db.update(agentWakeupRequests).set({ payload: { ...wake!.payload, queuedSteeringReservations: { [id]: { expectedTurnId: "turn-1",
      commentUpdatedAt: new Date(at).toISOString(), messageDigest: createHash("sha256").update("Message 1").digest("hex") } } } }).where(eq(agentWakeupRequests.id, wake!.id));
    const runId = await endedRun(task, at - MINUTE, at + 5 * MINUTE);
    await event(task, runId, 2, "item.started", { prpEvent: { turnId, itemId: `${turnId}:input:${id}`, payload: { kind: "userMessage" } } }, new Date(at + SECOND));
    return runId;
  }

  it.each([[1, true], [0, false]] as const)("answers as before for a chat's message that a run of conversation %i took (the chat is in 1)", async (generation, settled) => {
    const task = await seedTask({ chat: true }), { messages: [message], receipt } = await park(task, [at]);
    await endedRun(task, at + MINUTE, at + 2 * MINUTE, { messages: [message!.id], generation });
    await settle(task, await endedRun(task, at + 3 * MINUTE, at + 5 * MINUTE));
    expect((await receipt()).status).toBe(settled ? "coalesced" : "deferred_issue_execution");
  });

  // The older message sets how far back the reads go. The newer one is held to its own time.
  it.each([[0, 1], [1, 0]])("keeps the other of two messages parked when a run took one (%i of 0 and 1)", async (taken, left) => {
    const task = await seedTask(), { messages, receipt } = await park(task, [at, at + 10 * MINUTE]);
    const start = at + taken * 10 * MINUTE + MINUTE;
    await settle(task, await endedRun(task, start, start + MINUTE, { messages: [messages[taken]!.id] }));
    const parked = await receipt();
    expect(parked).toMatchObject({ status: "deferred_issue_execution", runId: null });
    expect(queuedCommentIdsFromWakePayload(parked.payload)).toEqual([messages[left]!.id]);
  });
});

import { randomUUID } from "node:crypto";
import { and, eq, inArray, sql, type SQL } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { activityLog, agents, agentWakeupRequests, authUsers, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRunEvents, heartbeatRuns,
  issueComments, issues } from "@paperclipai/db";
import { claimFirstTurnQueuedInput } from "../services/native-runtime/first-turn-queued-input.js";
import { checkStaleDroppedComments } from "../services/recovery/ownership-invariant-report.js";
import { deliveredQueuedCommentIds, firstTurnDeliveredCommentIds, firstTurnJoinAnsweredSql } from "../services/queued-comment-delivery.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { uniqueIssuePrefix } from "./helpers/issue-prefix.js";
import { captureClientQueries, explainGenericPlanTree, flattenRawPlan, type CapturedQuery } from "./helpers/query-plan.js";

// Fork: "was this waiting message already in a run's first turn" is asked for each waiting message. It read the saved
// context and result of every run the agent ever had on the task, so a long task with a few waiting messages read more
// than a million pages per question. A run that ended before the message was last changed cannot have taken it, but its end
// is another server's clock. So the runs that ended more than two hours before the message stay closed, and the answers
// must stay what they were.
const support = await getEmbeddedPostgresTestSupport();
const SCHEMA = "paperclip.first-turn-queued-input.v1";
const MINUTE = 60_000, HOUR = 60 * MINUTE;

type Task = { companyId: string; agentId: string; issueId: string };

/** The check as it was before runs were bounded by their end. The bounded check must give the same ids. */
function unboundedFirstTurnDeliveredSql({ companyId, issueId, agentId }: Task): SQL {
  return sql`exists (select 1 from ${heartbeatRuns} first_turn_run
      where first_turn_run.company_id = ${companyId} and first_turn_run.agent_id = ${agentId}
        and (first_turn_run.native_issue_id = ${issueId} or first_turn_run.context_snapshot->>'issueId' = ${issueId})
        and not coalesce(first_turn_run.result_json->'steeredWakeReleases' ? ${issueComments.id}::text, false)
        and first_turn_run.context_snapshot->'firstTurnQueuedInput'->>'schema' = 'paperclip.first-turn-queued-input.v1'
        and first_turn_run.context_snapshot->'firstTurnQueuedInput'->>'runId' = first_turn_run.id::text
        and first_turn_run.context_snapshot->'firstTurnQueuedInput'->'commentIds' ? ${issueComments.id}::text
        and (first_turn_run.context_snapshot->'firstTurnQueuedInput'->>'claimedAt')::timestamptz >= date_trunc('milliseconds', ${issueComments.updatedAt})
        and exists (select 1 from ${heartbeatRunEvents} accepted
          where accepted.company_id = ${companyId} and accepted.run_id = first_turn_run.id
            and accepted.event_type in ('turn.accepted', 'turn.started'))
        and ${firstTurnJoinAnsweredSql({ id: sql`first_turn_run.id`, companyId: sql`first_turn_run.company_id`,
          agentId: sql`first_turn_run.agent_id`, contextSnapshot: sql`first_turn_run.context_snapshot`,
          finishedAt: sql`first_turn_run.finished_at`, resultJson: sql`first_turn_run.result_json`,
          status: sql`first_turn_run.status`, nativeIssueId: sql`first_turn_run.native_issue_id` }, sql`${issueComments.id}`)})`;
}

/** Shared pages a plan touched, cached or not. A node's count includes its children and subplans. */
const pagesOf = (plan: Record<string, unknown>) => Number(plan["Shared Hit Blocks"] ?? 0) + Number(plan["Shared Read Blocks"] ?? 0);

const describePlan = (label: string, plan: Record<string, unknown>) => [`${label}: ${pagesOf(plan)} pages, ${plan["Actual Total Time"]} ms`,
  ...flattenRawPlan(plan).filter(node => node["Actual Loops"] !== 0).map(node => `  ${[node["Parent Relationship"], node["Subplan Name"], node["Node Type"], node["Join Type"], node["Alias"],
    node["Index Name"]].filter(Boolean).join(" ")} loops=${node["Actual Loops"]} rows=${node["Actual Rows"]} removed=${node["Rows Removed by Filter"] ?? 0}`
    + ` pages=${pagesOf(node)}${node["Join Filter"] ? `\n    join filter: ${node["Join Filter"]}` : ""}${node.Filter ? `\n    filter: ${node.Filter}` : ""}`)].join("\n");

describe.skipIf(!support.supported)("whether a waiting message was in a run's first turn, on a task with many runs", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-first-turn-bound-");
    db = createDb(database.connectionString, { maxConnections: 1, idleTimeoutSeconds: 0, maxLifetimeSeconds: 0 });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });

  async function seedTask(): Promise<Task> {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "First turn bound", issuePrefix: uniqueIssuePrefix("F") });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Long task", status: "in_progress", assigneeAgentId: agentId });
    return { companyId, agentId, issueId };
  }

  const unbounded = async (task: Task, commentIds: string[]) => new Set((await db.select({ id: issueComments.id }).from(issueComments)
    .where(and(eq(issueComments.companyId, task.companyId), eq(issueComments.issueId, task.issueId),
      inArray(issueComments.id, commentIds), unboundedFirstTurnDeliveredSql(task)))).map(row => row.id));

  /** The plan with the values known, which the server gets by default. With prepared statements it can get the generic one. */
  const explain = async ({ query, params }: CapturedQuery) => ((await db.$client.unsafe(
    `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ${query}`, params as never[]))[0]!["QUERY PLAN"] as Array<{ Plan: Record<string, unknown> }>)[0]!.Plan;

  /** Waiting messages, and runs that each hold a receipt and some hundred KB of saved context and result. */
  async function fill(task: Task, comments: { id: string; at: Date }[], runs: { id: string; startedAt: number; finishedAt: number | null; commentIds?: string[] }[]) {
    await db.insert(issueComments).values(comments.map(({ id, at }, index) => ({ id, companyId: task.companyId, issueId: task.issueId,
      authorType: "user" as const, authorUserId: "person", body: `Message ${index + 1}`, createdAt: at, updatedAt: at })));
    for (const run of runs) {
      // Every native run seals a receipt, also when nothing waited, so the receipt's own fields narrow nothing.
      const receipt = { schema: SCHEMA, runId: run.id, wakeupRequestIds: [], commentIds: run.commentIds ?? [randomUUID()],
        claimedAt: new Date(run.startedAt + 30_000).toISOString() };
      await db.$client`insert into heartbeat_runs (id, company_id, agent_id, native_issue_id, runtime_mode, status, created_at, started_at,
          finished_at, context_snapshot, result_json)
        select ${run.id}::uuid, ${task.companyId}::uuid, ${task.agentId}::uuid, ${task.issueId}::uuid, 'native', ${run.finishedAt === null ? "running" : "succeeded"},
          ${new Date(run.startedAt).toISOString()}::timestamptz, ${new Date(run.startedAt).toISOString()}::timestamptz,
          ${run.finishedAt === null ? null : new Date(run.finishedAt).toISOString()}::timestamptz,
          jsonb_build_object('issueId', ${task.issueId}::text, 'wakeReason', 'issue_commented', 'firstTurnQueuedInput', ${JSON.stringify(receipt)}::text::jsonb,
            'paperclipTaskMarkdown', (select string_agg(md5(random()::text), '') from generate_series(1, 9000))),
          jsonb_build_object('summary', (select string_agg(md5(random()::text), '') from generate_series(1, 6000)))`;
    }
    await db.insert(heartbeatRunEvents).values(runs.map(run => ({ companyId: task.companyId, agentId: task.agentId, runId: run.id, seq: 1,
      eventType: "turn.accepted" })));
    await db.$client.unsafe("VACUUM ANALYZE heartbeat_runs");
    await db.$client.unsafe("VACUUM ANALYZE heartbeat_run_events");
    await db.$client.unsafe("VACUUM ANALYZE issue_comments");
  }

  it("opens only the runs that ended after the message or in the two hours before it, not the task's whole run history", async () => {
    const task = await seedTask();
    const start = Date.parse("2026-01-05T08:00:00.000Z");
    const RUNS = 280, YOUNGER = 3;
    // Run g starts every ten minutes, seals its first turn after 30 s and ends after eight minutes; the last one still works.
    const runs = Array.from({ length: RUNS }, (_, g) => ({ id: randomUUID(), startedAt: start + g * 10 * MINUTE }));
    // Written after run 277 ended and before run 278 starts: 277 of the 280 runs were over.
    const lastOver = runs[RUNS - YOUNGER - 1]!;
    const comments = Array.from({ length: 6 }, (_, index) => ({ id: randomUUID(), at: new Date(lastOver.startedAt + 9.5 * MINUTE + index * 1_000) }));
    const taken = new Map([[runs[RUNS - 3]!.id, [comments[0]!.id, comments[1]!.id]], [runs[RUNS - 1]!.id, [comments[2]!.id]]]);
    await fill(task, comments, runs.map((run, g) => ({ ...run, finishedAt: g < RUNS - 1 ? run.startedAt + 8 * MINUTE : null, commentIds: taken.get(run.id) })));
    const [size] = await db.$client<{ context: number; result: number }[]>`select min(pg_column_size(context_snapshot)) as context,
      min(pg_column_size(result_json)) as result from heartbeat_runs where company_id = ${task.companyId}`;
    expect(size!.context).toBeGreaterThan(200_000);
    expect(size!.result).toBeGreaterThan(150_000);

    const commentIds = comments.map(comment => comment.id);
    const now = await captureClientQueries(db, () => firstTurnDeliveredCommentIds(db, { ...task, commentIds }));
    const before = await captureClientQueries(db, () => unbounded(task, commentIds));
    expect([...now.result].sort()).toEqual(commentIds.slice(0, 3).sort());
    expect([...before.result].sort()).toEqual(commentIds.slice(0, 3).sort());
    expect(now.queries).toHaveLength(1);
    expect(before.queries).toHaveLength(1);

    const beforePlan = await explain(before.queries[0]!);
    for (const [label, plan] of [["this check", await explain(now.queries[0]!)],
      ["this check, generic plan", await explainGenericPlanTree(db, now.queries[0]!)]] as const) {
      // 15 of the 280 runs may be opened, about a twentieth. A tenth leaves room for the index and row pages.
      expect(pagesOf(plan), `${describePlan(label, plan)}\n${describePlan("without the bound", beforePlan)}`)
        .toBeLessThan(pagesOf(beforePlan) / 10);
    }
  }, 240_000);

  it("opens a run that ended up to two hours before the message, and none that ended earlier", async () => {
    const RUNS = 10, at = Date.parse("2026-01-25T08:00:00.000Z");
    /** Pages read, by both forms, for one message on a task whose ten runs all ended this long before it. */
    async function pagesFor(endedBefore: number) {
      const task = await seedTask(), comment = { id: randomUUID(), at: new Date(at) };
      await fill(task, [comment], Array.from({ length: RUNS }, () => ({ id: randomUUID(), startedAt: at - endedBefore - 8 * MINUTE, finishedAt: at - endedBefore })));
      const now = await captureClientQueries(db, () => firstTurnDeliveredCommentIds(db, { ...task, commentIds: [comment.id] }));
      const before = await captureClientQueries(db, () => unbounded(task, [comment.id]));
      expect([now.result.size, before.result.size]).toEqual([0, 0]);
      return { bounded: pagesOf(await explain(now.queries[0]!)), unbounded: pagesOf(await explain(before.queries[0]!)) };
    }
    // The runs are alike, so the pages count the runs that were opened, against a task whose runs all ended after the message.
    const all = await pagesFor(-MINUTE), opened: Record<string, { bounded: number; unbounded: number }> = {};
    for (const [name, endedBefore] of [["90 seconds", 90_000], ["1 hour", HOUR], ["2 hours less 1 ms", 2 * HOUR - 1],
      ["2 hours and 1 ms", 2 * HOUR + 1], ["1 day", 24 * HOUR], ["10 days", 240 * HOUR]] as const) {
      const pages = await pagesFor(endedBefore);
      opened[name] = { bounded: Math.round(RUNS * pages.bounded / all.bounded), unbounded: Math.round(RUNS * pages.unbounded / all.unbounded) };
    }
    expect(opened).toEqual({ "90 seconds": { bounded: RUNS, unbounded: RUNS }, "1 hour": { bounded: RUNS, unbounded: RUNS },
      "2 hours less 1 ms": { bounded: RUNS, unbounded: RUNS }, "2 hours and 1 ms": { bounded: 0, unbounded: RUNS },
      "1 day": { bounded: 0, unbounded: RUNS }, "10 days": { bounded: 0, unbounded: RUNS } });
  }, 120_000);

  type Made = { edited?: number; claimed?: number; finished: number | null; status?: string; accepted?: boolean; released?: boolean;
    receiptOf?: "own" | "previous"; listed?: boolean; wakeReason?: string; binding?: "both" | "native" | "context"; agentId?: string; issueId?: string };
  /** One message and the run that did (or did not) take it. Times are ms after the message's last change, by the writing server's clock. */
  async function makeUp(task: Task, made: Made[]) {
    const changedAt = Date.parse("2026-01-05T08:00:00.123Z");
    const rows = made.map((entry, index) => ({ ...entry, commentId: randomUUID(), runId: randomUUID(), at: changedAt + index * 7_000 }));
    // Real rows keep microseconds; the receipt's and the run's own times are whole milliseconds.
    await db.insert(issueComments).values(rows.map(row => ({ id: row.commentId, companyId: task.companyId, issueId: task.issueId,
      authorType: "user" as const, authorUserId: "person", body: "Message", createdAt: new Date(row.at - MINUTE),
      updatedAt: sql`${new Date(row.at).toISOString()}::timestamptz + interval '456 microseconds'` })));
    await db.insert(heartbeatRuns).values(rows.map(row => ({ id: row.runId, companyId: task.companyId, agentId: row.agentId ?? task.agentId,
      runtimeMode: "native", nativeIssueId: row.binding === "context" ? null : row.issueId ?? task.issueId,
      status: row.status ?? (row.finished === null ? "running" : "succeeded"), startedAt: new Date(row.at - 2 * MINUTE),
      finishedAt: row.finished === null ? null : new Date(row.at + row.finished),
      contextSnapshot: { ...(row.binding === "native" ? {} : { issueId: row.issueId ?? task.issueId }), wakeReason: row.wakeReason ?? "issue_commented",
        firstTurnQueuedInput: { schema: SCHEMA, runId: row.receiptOf === "previous" ? randomUUID() : row.runId, wakeupRequestIds: [],
          commentIds: row.listed === false ? [randomUUID()] : [row.commentId], claimedAt: new Date(row.at + (row.claimed ?? 0)).toISOString() } },
      resultJson: row.released ? { steeredWakeReleases: [row.commentId] } : { summary: "Done" } })));
    const accepted = rows.filter(row => row.accepted !== false);
    if (accepted.length) await db.insert(heartbeatRunEvents).values(accepted.map(row => ({ companyId: task.companyId, agentId: task.agentId,
      runId: row.runId, seq: 1, eventType: "turn.accepted" })));
    return rows.map(row => row.commentId);
  }

  async function sameAnswers(task: Task, commentIds: string[]) {
    const now = await firstTurnDeliveredCommentIds(db, { ...task, commentIds });
    expect([...now].sort()).toEqual([...await unbounded(task, commentIds)].sort());
    // The wake queue asks the same question inside its wider delivery check.
    expect([...await deliveredQueuedCommentIds(db, { ...task, commentIds })].sort()).toEqual([...now].sort());
    return now;
  }

  it.each<[string, Made, boolean]>([
    ["taken, and the run ended later", { claimed: 1_000, finished: 5 * MINUTE }, true],
    ["taken by a run bound to the task by its native column only", { claimed: 1_000, finished: 5 * MINUTE, binding: "native" }, true],
    ["taken by a run bound to the task by its context only", { claimed: 1_000, finished: 5 * MINUTE, binding: "context" }, true],
    ["taken by a run that failed later", { claimed: 1_000, finished: 5 * MINUTE, status: "failed" }, true],
    ["taken by a run that still works", { claimed: 1_000, finished: null }, true],
    ["taken by a run that ended in the same second, and in the same millisecond as the message", { claimed: 0, finished: 0 }, true],
    ["taken by a run that ended 30 s before the message by its own server's clock", { claimed: 1_000, finished: -30_000 }, true],
    ["taken by a run whose saved end lies 90 s before its claim", { claimed: 1_000, finished: -89_000 }, true],
    ["taken by a run whose saved end lies exactly a minute before its claim", { claimed: 0, finished: -MINUTE }, true],
    ["taken by a run whose saved end lies 2 hours less 1 ms before its claim", { claimed: 0, finished: 1 - 2 * HOUR }, true],
    ["edited after the run took it, before the run ended", { claimed: -1_000, finished: 5 * MINUTE }, false],
    ["edited after the run took it and ended", { claimed: -10 * MINUTE, finished: -5 * MINUTE }, false],
    ["named by a receipt a retry copied from the run before it", { claimed: 1_000, finished: 5 * MINUTE, receiptOf: "previous" }, false],
    ["taken by a run whose provider never accepted the turn", { claimed: 1_000, finished: 5 * MINUTE, accepted: false }, false],
    ["steered into the run and given back at its end", { claimed: 1_000, finished: 5 * MINUTE, released: true }, false],
    ["taken by a chat's report run that ended without a reply", { claimed: 1_000, finished: 5 * MINUTE, wakeReason: "chat_task_completed" }, false],
    ["taken by a chat's report run that still works", { claimed: 1_000, finished: null, wakeReason: "chat_task_completed" }, true],
  ])("answers as before for a message %s", async (_name, made, delivered) => {
    const task = await seedTask();
    const [commentId] = await makeUp(task, [made]);
    expect([...await sameAnswers(task, [commentId!])]).toEqual(delivered ? [commentId] : []);
  });

  it("answers as before when a retry carries the receipt of a run that did take the message", async () => {
    const task = await seedTask();
    const [commentId] = await makeUp(task, [{ claimed: 1_000, finished: 2 * MINUTE }]);
    const [first] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, task.companyId));
    const retryId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: retryId, companyId: task.companyId, agentId: task.agentId, runtimeMode: "native",
      nativeIssueId: task.issueId, status: "running", retryOfRunId: first!.id, startedAt: new Date(first!.finishedAt!.getTime() + 1_000),
      contextSnapshot: first!.contextSnapshot });
    await db.insert(heartbeatRunEvents).values({ companyId: task.companyId, agentId: task.agentId, runId: retryId, seq: 1, eventType: "turn.accepted" });
    // The first run's own receipt counts. The copy alone does not: once the first run gave the message back, nobody has it.
    expect([...await sameAnswers(task, [commentId!])]).toEqual([commentId]);
    await db.update(heartbeatRuns).set({ resultJson: { steeredWakeReleases: [commentId!] } }).where(eq(heartbeatRuns.id, first!.id));
    expect([...await sameAnswers(task, [commentId!])]).toEqual([]);
  });

  it("answers as before for every combination of claim, end, receipt, acceptance and release on one task", async () => {
    const task = await seedTask();
    const made: Made[] = [];
    for (const claimed of [-1_000, 0, 5_000])
      for (const ended of [null, -30_000, 0, 10 * MINUTE])
        for (const receiptOf of ["own", "previous"] as const)
          for (const accepted of [true, false])
            for (const released of [true, false])
              for (const listed of [true, false])
                for (const wakeReason of ["issue_commented", "chat_task_completed"])
                  made.push({ claimed, finished: ended === null ? null : claimed + ended, receiptOf, accepted, released, listed, wakeReason });
    const commentIds = await makeUp(task, made);
    const delivered = await sameAnswers(task, commentIds);
    // Own receipt that lists the message, accepted, not given back, claimed at or after its last change. That is 2 claims
    // by 4 ends by 2 wake reasons, less the 6 report runs that ended without a reply.
    expect(commentIds.filter(id => delivered.has(id))).toEqual(commentIds.filter((_, index) => {
      const entry = made[index]!;
      return entry.claimed! >= 0 && entry.receiptOf === "own" && entry.accepted && !entry.released && entry.listed
        && (entry.wakeReason !== "chat_task_completed" || entry.finished === null);
    }));
    expect(delivered.size).toBe(10);
  });

  /** A person's saved message that waits for the task's next run. */
  async function waitingMessage(task: Task, at: Date) {
    const commentId = randomUUID(), userId = randomUUID(), text = "Include staging too";
    await db.insert(authUsers).values({ id: userId, name: "Person", email: `${userId}@example.test`, createdAt: at, updatedAt: at });
    await db.insert(issueComments).values({ id: commentId, companyId: task.companyId, issueId: task.issueId, authorType: "user", authorUserId: userId,
      body: text, createdAt: at, updatedAt: at });
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId: task.companyId, agentId: task.agentId, source: "automation", triggerDetail: "system",
      reason: "issue_execution_deferred", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId,
      payload: { issueId: task.issueId, commentId, _paperclipWakeContext: { issueId: task.issueId, taskId: task.issueId, wakeReason: "issue_commented",
        source: "issue.comment", wakeCommentId: commentId, wakeCommentIds: [commentId] } } }).returning({ id: agentWakeupRequests.id });
    /** The product's own claim, at the start of a run that now works on the task. The provider then accepts the turn. */
    const claim = async (runId: string) => {
      await db.insert(heartbeatRuns).values({ id: runId, companyId: task.companyId, agentId: task.agentId, status: "running", runtimeMode: "native",
        runtimeModeResolvedAt: new Date(), nativeIssueId: task.issueId, responsibleUserId: userId, startedAt: new Date(), contextSnapshot: { issueId: task.issueId } });
      await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, task.issueId));
      const input = await claimFirstTurnQueuedInput(db, { ...task, runId });
      await db.insert(heartbeatRunEvents).values({ companyId: task.companyId, agentId: task.agentId, runId, seq: 1, eventType: "turn.accepted" });
      return input;
    };
    return { commentId, text, wakeId: wake!.id, claim };
  }

  it.each([["90 s", 90_000], ["2 hours less 1 s", 2 * HOUR - 1_000]])("gives a message to one run only when that run's saved end lies %s before its claim", async (_name, early) => {
    const task = await seedTask(), { text, claim } = await waitingMessage(task, new Date()), first = randomUUID();
    expect(await claim(first)).toContain(text);
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, first));
    const claimedAt = (run!.contextSnapshot as { firstTurnQueuedInput: { claimedAt: string } }).firstTurnQueuedInput.claimedAt;
    await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date(Date.parse(claimedAt) - early) }).where(eq(heartbeatRuns.id, first));
    expect(await claim(randomUUID())).toBeNull();
  });

  it("keeps a message that no run took: its alarm is raised, the next run gets it, and then the alarm ends", async () => {
    const task = await seedTask(), at = Date.now() - 10 * MINUTE, message = await waitingMessage(task, new Date(at));
    // One run ended three hours before the message, one worked on when it came. Neither took it, and the second closed the task.
    for (const [startedAt, finishedAt] of [[at - 4 * HOUR, at - 3 * HOUR], [at - 5 * MINUTE, at + MINUTE]] as const) {
      const id = randomUUID();
      await db.insert(heartbeatRuns).values({ id, companyId: task.companyId, agentId: task.agentId, status: "succeeded", runtimeMode: "native", nativeIssueId: task.issueId,
        startedAt: new Date(startedAt), finishedAt: new Date(finishedAt), contextSnapshot: { issueId: task.issueId, wakeReason: "issue_commented",
          firstTurnQueuedInput: { schema: SCHEMA, runId: id, wakeupRequestIds: [], commentIds: [], claimedAt: new Date(startedAt + 1_000).toISOString() } } });
      await db.insert(heartbeatRunEvents).values({ companyId: task.companyId, agentId: task.agentId, runId: id, seq: 1, eventType: "turn.accepted" });
    }
    const close = () => db.update(issues).set({ status: "done", executionRunId: null }).where(eq(issues.id, task.issueId));
    await db.insert(activityLog).values({ companyId: task.companyId, actorType: "agent", actorId: task.agentId, action: "issue.updated", entityType: "issue",
      entityId: task.issueId, details: { status: "done" } });
    const saved = (status: string, error: string | null) => db.update(agentWakeupRequests).set({ status, error }).where(eq(agentWakeupRequests.id, message.wakeId));
    const alarms = async () => (await checkStaleDroppedComments(db, new Date(), 50)).filter(alarm => alarm.companyId === task.companyId).map(alarm => alarm.recordId);
    await close();
    await saved("cancelled", "continuation_task_ownership_changed");
    expect(await alarms()).toEqual([message.commentId]);

    await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, task.issueId));
    await saved("deferred_issue_execution", null);
    const next = randomUUID();
    expect(await message.claim(next)).toContain(message.text);
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, next));
    await close();
    await saved("cancelled", "continuation_task_ownership_changed");
    expect(await alarms()).toEqual([]);
  });
});

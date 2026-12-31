// test-budget:allow-standalone-db: measure the real issue history plan with isolated event statistics.
import { randomBytes, randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { sql } from "drizzle-orm";
import { expect, it } from "vitest";
import { activityLog, agents, companies, createDb, heartbeatRuns, issueComments, issues, issueThreadInteractions,
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, startEmbeddedPostgresTestDatabase } from "@paperclipai/db";
import { activityRoutes } from "../routes/activity.js";
import { activityService } from "../services/activity.js";
import { queryWorkPreviewsForRuns } from "../services/heartbeat/run-work-preview.js";
import { readQueuedInteractionResponse } from "../services/queued-interaction-response.js";
import { captureClientQueries, flattenRawPlan } from "./helpers/query-plan.js";

type Plan = { "Relation Name"?: string; Alias?: string; "Actual Rows": number; "Actual Loops": number; Plans?: Plan[] };
// PostgreSQL numbers an alias that the query uses twice (e_1). "later" looks for a further answer of the same turn.
function previewRows(plan: Plan): number {
  const rows = plan["Relation Name"] === "heartbeat_run_events" && /^(?:e|c|later)(?:_\d+)?$/.test(plan.Alias ?? "")
    ? plan["Actual Rows"] * plan["Actual Loops"] : 0;
  return rows + (plan.Plans ?? []).reduce((sum, child) => sum + previewRows(child), 0);
}

it("keeps the whole chat run list but only reads work for the recent window or explicitly requested runs", async () => {
  const postgres = await startEmbeddedPostgresTestDatabase("issue-preview-");
  const db = createDb(postgres.connectionString);
  try {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), commentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "History", issuePrefix: "HIST" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Writer" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Chat", conversationAgentId: agentId,
      conversationUserId: "local-board", assigneeAgentId: agentId, conversationState: "waiting" });
    const replyId = randomUUID();
    const runs = Array.from({ length: 169 }, (_, i) => ({
      id: randomUUID(), companyId, agentId, issueId: i % 2 === 0 && i < 162 ? issueId : null,
      runtimeMode: "native", status: "succeeded", livenessState: "completed",
      createdAt: new Date(Date.UTC(2026, 0, 1, 0, 0, 169 - i)),
      contextSnapshot: { issueId, wakeCommentId: i === 168 ? commentId : randomUUID() },
      resultJson: i === 168 ? { presentationDecision: { chosenSource: "existing_issue_comment", commentId: replyId } } : null,
    }));
    await db.insert(heartbeatRuns).values(runs);
    const oldest = runs.at(-1)!;
    await db.insert(issueComments).values({ companyId, issueId, id: replyId, body: "Answer", createdByRunId: oldest.id });
    await db.insert(activityLog).values(runs.filter(run => !run.issueId).map(run => ({ companyId, actorType: "agent",
      actorId: agentId, action: "issue.updated", entityType: "issue", entityId: issueId, runId: run.id })));
    await db.execute(sql`insert into heartbeat_run_events (company_id, run_id, agent_id, seq, event_type, payload)
      select company_id, id, agent_id, n, 'research.completed', jsonb_build_object('prpEvent', jsonb_build_object(
        'schema', 'paperclip.prp.event.v1', 'schemaVersion', 1, 'runId', id::text, 'eventType', 'research.completed',
        'payload', '{"schema":"paperclip.research.v1","researchId":"search","status":"completed"}'::jsonb))
      from heartbeat_runs cross join generate_series(1, 6) n where company_id = ${companyId}`);
    await db.execute(sql`insert into heartbeat_run_events (company_id, run_id, agent_id, seq, event_type, payload)
      select company_id, id, agent_id, 7, 'context.compacted',
        '{"prpEvent":{"payload":{"schema":"paperclip.context.compacted.v1","preTokens":80,"postTokens":20}}}'::jsonb
      from heartbeat_runs where company_id = ${companyId}`);
    await db.execute(sql`analyze heartbeat_run_events`);
    const app = express();
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "local_implicit", companyIds: [companyId], userId: "local-board" };
      next();
    });
    app.use("/api", activityRoutes(db));
    const url = `/api/issues/${issueId}/runs`;
    const queries: { query: string; parameters: unknown[] }[] = [];
    db.$client.options.debug = (_, query, parameters) => {
      if (query.includes("from heartbeat_run_events e") && query.includes("from heartbeat_run_events c")) {
        queries.push({ query, parameters: [...parameters] });
      }
    };
    const { body: rows } = await request(app).get(url).expect(200);
    expect(rows.map((row: { runId: string }) => row.runId)).toEqual(runs.map(run => run.id));
    expect(rows.at(-1)).toMatchObject({ status: "succeeded", agentId, wakeCommentId: commentId,
      nativeAnswerCompletions: [expect.objectContaining({ commentId: replyId })] });
    expect(queries).toHaveLength(1);
    const [statement] = queries;
    const [explain] = await db.$client.unsafe(`EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ${statement!.query}`, statement!.parameters as never[]);
    const examined = previewRows((explain!["QUERY PLAN"] as { Plan: Plan }[])[0]!.Plan);
    // Six work events and one compaction per run. Count the actual subplan work, not just returned marks.
    expect(examined).toBe(14);
    const preview = [expect.objectContaining({ kind: "progress", name: "research" }),
      expect.objectContaining({ kind: "compaction", preTokens: 80, postTokens: 20 })];
    expect(rows[0].workPreview).toEqual(preview);
    expect(rows[1].workPreview).toEqual(preview);
    expect(rows.slice(2).every((row: object) => !("workPreview" in row))).toBe(true);
    expect((await request(app).get(url).query({ view: "recent" }).expect(200)).body).toEqual(rows.slice(0, 2));
    const older = runs.slice(-3);
    for (const query of [{ runIds: older.map(run => run.id).join(",") },
      { requestCommentIds: older.map(run => run.contextSnapshot.wakeCommentId).join(",") }]) {
      expect((await request(app).get(url).query(query).expect(200)).body)
        .toEqual(rows.slice(-3).map((row: object) => ({ ...row, workPreview: preview })));
    }
  } finally {
    await db.$client.end();
    await postgres.cleanup();
  }
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

it("only looks up provider activity definitions for possible activity receipts", async () => {
  const postgres = await startEmbeddedPostgresTestDatabase("preview-activity-");
  const db = createDb(postgres.connectionString);
  try {
    const companyId = randomUUID(), agentId = randomUUID(), runId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Preview", issuePrefix: "PRE" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, runtimeMode: "native" });
    await db.execute(sql`insert into heartbeat_run_events (company_id, run_id, agent_id, seq, event_type, payload)
      select ${companyId}, ${runId}, ${agentId}, n, kind, jsonb_build_object('prpEvent', jsonb_build_object(
        'schema', 'paperclip.prp.event.v1', 'schemaVersion', 1, 'runId', ${runId}::text, 'eventType', kind,
        'payload', case when n = 1 then '{"schema":"paperclip.research.v1","researchId":"r"}'::jsonb
          else jsonb_build_object('name', 'check', 'id', n) end))
      from (select n, case when n = 1 then 'research.completed' else 'verification.recorded' end kind
        from generate_series(1, 101) n) receipts`);
    const queries: { query: string; parameters: unknown[] }[] = [];
    db.$client.options.debug = (_, query, parameters) => {
      if (query.includes("from heartbeat_run_events e")) queries.push({ query, parameters: [...parameters] });
    };
    const marks = (await queryWorkPreviewsForRuns(db, companyId, [runId])).get(runId)!;
    expect(marks.filter(mark => mark.kind === "check")).toHaveLength(100);
    expect(marks.filter(mark => mark.name === "research")).toHaveLength(1);
    const [statement] = queries;
    // Reproduce the nested loop on a busy history even when a small fixture gets a hash join.
    const explain = await db.$client.begin(async tx => {
      await tx`set local enable_hashjoin = off`;
      await tx`set local enable_mergejoin = off`;
      const [row] = await tx.unsafe(`EXPLAIN (ANALYZE, FORMAT JSON) ${statement!.query}`, statement!.parameters as never[]);
      return row!["QUERY PLAN"] as { Plan: Record<string, unknown> }[];
    });
    const nodes = flattenRawPlan(explain[0]!.Plan);
    // PostgreSQL can materialize the small values table once and still compare every
    // check with every activity definition. Count rejected pairs, not table scans.
    const rejected = nodes.reduce((sum, node) => sum + Number(node["Rows Removed by Join Filter"] ?? 0) * Number(node["Actual Loops"]), 0);
    expect(rejected).toBeLessThan(100);
  } finally {
    await db.$client.end();
    await postgres.cleanup();
  }
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

it("chooses the latest two owned runs before unpacking wide history rows", async () => {
  const postgres = await startEmbeddedPostgresTestDatabase("issue-winners-");
  const db = createDb(postgres.connectionString);
  try {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), other = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "History", issuePrefix: "WIDE" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Writer" });
    await db.insert(issues).values([{ id: issueId, companyId, title: "Long task" }, { id: other, companyId, title: "Parent" }]);
    // Incompressible context forces out-of-line storage. None of these older contexts should be projected.
    const pad = randomBytes(49152).toString("base64");
    await db.execute(sql`insert into heartbeat_runs (company_id, agent_id, issue_id, status, created_at, context_snapshot)
      select ${companyId}, ${agentId}, ${issueId}, 'succeeded', '2026-01-01'::timestamptz + n * interval '1 second',
        jsonb_build_object('detail', ${pad}::text) from generate_series(1, 458) n`);
    const direct = randomUUID(), legacy = randomUUID(), parent = randomUUID(), commentId = randomUUID();
    const tied = new Date("2026-01-02T00:00:00Z");
    await db.insert(heartbeatRuns).values([
      { id: direct, companyId, agentId, issueId, createdAt: tied, contextSnapshot: { wakeCommentId: commentId } },
      { id: legacy, companyId, agentId, createdAt: tied },
      { id: parent, companyId, agentId, issueId: other, createdAt: new Date("2026-01-03T00:00:00Z") },
    ]);
    await db.insert(activityLog).values([parent, legacy, direct, legacy].map(runId => ({ companyId, actorType: "agent",
      actorId: agentId, action: "issue.updated", entityType: "issue", entityId: issueId, runId })));
    await db.execute(sql`analyze heartbeat_runs`);
    const queries: { query: string; parameters: unknown[] }[] = [];
    db.$client.options.debug = (_, query, parameters) => {
      if (query.startsWith("select ") && query.includes("select matched_runs.run_id")) {
        queries.push({ query, parameters: [...parameters] });
      }
    };
    const recent = await activityService(db).runsForIssue(companyId, issueId, null, 2, undefined, { skipLivenessBackfill: true });
    expect(recent.map(run => run.runId)).toEqual([direct, legacy].sort().reverse());
    expect(recent.find(run => run.runId === direct)?.wakeCommentId).toBe(commentId);
    expect(queries).toHaveLength(1);
    const statement = queries[0]!;
    const [explain] = await db.$client.unsafe(`EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ${statement.query}`, statement.parameters as never[]);
    const [{ Plan: plan }] = explain!["QUERY PLAN"] as [{ Plan: { "Shared Hit Blocks": number; "Shared Read Blocks": number } }];
    // Count hits as well as disk reads: a warm cache must not hide repeated JSON expansion.
    expect(plan["Shared Hit Blocks"] + plan["Shared Read Blocks"]).toBeLessThan(20_000);
  } finally {
    await db.$client.end();
    await postgres.cleanup();
  }
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

it("checks a queued answer against the task's runs, not every run by its assignee", async () => {
  const postgres = await startEmbeddedPostgresTestDatabase("queued-answer-");
  const db = createDb(postgres.connectionString, { maxConnections: 1 });
  try {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), other = randomUUID();
    const interactionId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Queue", issuePrefix: "QUEUE" });
    await db.insert(agents).values({ companyId, id: agentId, name: "Writer" });
    await db.insert(issues).values([issueId, other].map(id => ({ id, companyId, title: "Review", assigneeAgentId: agentId })));
    await db.insert(issueThreadInteractions).values({ companyId, issueId, id: interactionId, kind: "request_confirmation",
      status: "accepted", continuationPolicy: "wake_assignee", resolvedAt: new Date(), payload: { version: 1, prompt: "Proceed?" } });
    // The average agent has very few runs. This assignee has 1,811, but only 82 belong to the task.
    await db.execute(sql`insert into agents (company_id, name) select ${companyId}, 'Agent ' || n from generate_series(1, 1500) n`);
    await db.execute(sql`insert into heartbeat_runs (company_id, agent_id, status, started_at, finished_at, context_snapshot)
      select company_id, id, 'succeeded', now(), now(), jsonb_build_object('issueId', ${other}::text)
      from agents where company_id = ${companyId} and id <> ${agentId}`);
    await db.execute(sql`insert into heartbeat_runs (company_id, agent_id, status, started_at, finished_at, context_snapshot)
      select ${companyId}, ${agentId}, 'succeeded', now(), now(),
        jsonb_build_object('issueId', case when n <= 82 then ${issueId}::text else ${other}::text end)
      from generate_series(1, 1811) n`);
    await db.execute(sql`insert into heartbeat_run_events (company_id, run_id, agent_id, seq, event_type)
      select company_id, id, agent_id, n, 'text.delta' from heartbeat_runs cross join generate_series(1, 12) n
      where company_id = ${companyId}`);
    await db.execute(sql`insert into issue_comments (company_id, issue_id, created_by_run_id, author_agent_id, author_type, body)
      select company_id, issue_id, id, agent_id, 'agent', 'Other reply' from heartbeat_runs where company_id = ${companyId}`);
    await db.execute(sql`analyze agents, heartbeat_runs, issues, issue_comments, heartbeat_run_events, issue_thread_interactions`);
    const { queries, result } = await captureClientQueries(db, () => readQueuedInteractionResponse(db, companyId, issueId,
      { mutation: "interaction", interactionId, interactionStatus: "accepted" }));
    expect(result?.source.interactionId).toBe(interactionId);
    const statement = queries.find(q => q.query.includes("response_read"))!;
    const [explain] = await db.$client.unsafe(`EXPLAIN (ANALYZE, FORMAT JSON) ${statement.query}`, statement.params as never[]);
    const nodes = flattenRawPlan((explain!["QUERY PLAN"] as { Plan: Record<string, unknown> }[])[0]!.Plan);
    const examined = nodes.filter(n => n["Relation Name"] === "heartbeat_runs").reduce((total, n) => total +
      Number(n["Actual Loops"]) * (Number(n["Actual Rows"]) + Number(n["Rows Removed by Filter"] ?? 0)), 0);
    // Both the receipt and the direct delivery check may read the task's runs.
    expect(examined).toBeLessThan(500);
  } finally {
    await db.$client.end();
    await postgres.cleanup();
  }
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

it("checks chat ownership on the distinct activity candidates, not every agent's run history", async () => {
  const postgres = await startEmbeddedPostgresTestDatabase("issue-candidates-");
  const db = createDb(postgres.connectionString, { maxConnections: 1 });
  try {
    const companyId = randomUUID(), outside = randomUUID(), issueId = randomUUID(), other = randomUUID();
    const writers = Array.from({ length: 55 }, (_, i) => ({ companyId, id: randomUUID(), name: `Writer ${i}` }));
    const agentId = writers[0]!.id;
    await db.insert(companies).values([{ id: companyId, name: "Busy", issuePrefix: "BUSY" },
      { id: outside, name: "Other", issuePrefix: "OUT" }]);
    await db.insert(agents).values(writers);
    await db.insert(issues).values([{ id: issueId, companyId, title: "Chat", conversationAgentId: agentId,
      conversationUserId: "local-board", assigneeAgentId: agentId, conversationState: "waiting" },
      { id: other, companyId, title: "Other task" }]);
    // A few busy agents among many quiet ones make a company/agent lookup look cheap to the planner.
    await db.execute(sql`insert into agents (company_id, name) select ${outside}, 'Peer ' || n from generate_series(1, 6400) n`);
    await db.execute(sql`insert into heartbeat_runs (company_id, agent_id, status)
      select company_id, id, 'succeeded' from agents where company_id = ${outside}`);
    await db.execute(sql`insert into heartbeat_runs (company_id, agent_id, issue_id, status)
      select ${companyId}, (${sql.param(writers.map(w => w.id))}::uuid[])[1 + n % 55], ${other}, 'succeeded'
      from generate_series(1, 46526) n`);
    const commentId = randomUUID();
    const ids = Array.from({ length: 172 }, () => randomUUID()).sort().reverse();
    await db.insert(heartbeatRuns).values(ids.map((id, i) => ({ id, companyId, agentId, issueId, status: "succeeded",
      contextSnapshot: { issueId, wakeCommentIds: i === 1 ? [commentId] : [] },
      createdAt: new Date(Date.UTC(2026, 0, 1, 0, 0, 172 - Math.max(i, 1))) })));
    // Recreate legacy activity-only rows after the scope trigger fills issue_id. Tie the newest one with a direct run.
    await db.execute(sql`update heartbeat_runs set issue_id = null where id = any(${sql.param(ids.filter((_, i) => i % 2 === 1))}::uuid[])`);
    const conflicting = randomUUID(), unbound = randomUUID();
    await db.insert(heartbeatRuns).values([{ id: conflicting, companyId, agentId, issueId: other, contextSnapshot: { issueId } },
      { id: unbound, companyId, agentId }]);
    await db.execute(sql`insert into activity_log (company_id, actor_type, actor_id, action, entity_type, entity_id, run_id)
      select ${companyId}, 'agent', ${agentId}, 'issue.updated', 'issue', ${issueId},
        (${sql.param([...ids, conflicting, unbound])}::uuid[])[1 + n % 174] from generate_series(1, 3000) n`);
    // Without other tasks' activity, the planner knows the table has only 174 distinct run IDs.
    await db.execute(sql`insert into activity_log (company_id, actor_type, actor_id, action, entity_type, entity_id, run_id)
      select company_id, 'agent', agent_id::text, 'issue.updated', 'issue', issue_id::text, id
      from heartbeat_runs where company_id = ${companyId} and issue_id = ${other} limit 6000`);
    await db.execute(sql`analyze heartbeat_runs`);
    await db.execute(sql`analyze agents`);
    await db.execute(sql`analyze activity_log`);
    const queries: { query: string; parameters: unknown[] }[] = [];
    db.$client.options.debug = (_, query, parameters) => {
      if (query.startsWith("select ") && query.includes("select matched_runs.run_id")) {
        queries.push({ query, parameters: [...parameters] });
      }
    };
    const recent = await activityService(db).runsForIssue(companyId, issueId, null, 2, undefined, { skipLivenessBackfill: true });
    expect(recent.map(run => run.runId)).toEqual(ids.slice(0, 2));
    const requested = await activityService(db).runsForIssue(companyId, issueId, null, undefined, undefined,
      { skipLivenessBackfill: true, requestCommentIds: [commentId] });
    expect(requested).toEqual([recent[1]]);
    expect(queries).toHaveLength(2);
    function runRows(node: Plan & { "Rows Removed by Filter"?: number }): number {
      const rows = node["Relation Name"] === "heartbeat_runs"
        ? node["Actual Loops"] * (node["Actual Rows"] + (node["Rows Removed by Filter"] ?? 0)) : 0;
      return rows + (node.Plans ?? []).reduce((sum, child) => sum + runRows(child), 0);
    }
    // Room for both arms and the final projection, not a scan of the company or one lookup per activity.
    for (const [index, statement] of queries.entries()) {
      const [explain] = await db.$client.unsafe(`EXPLAIN (ANALYZE, FORMAT JSON) ${statement.query}`, statement.parameters as never[]);
      const examined = runRows((explain!["QUERY PLAN"] as { Plan: Plan }[])[0]!.Plan);
      expect.soft(examined, index === 0 ? "latest runs" : "request comments").toBeLessThan(1000);
    }
  } finally {
    await db.$client.end();
    await postgres.cleanup();
  }
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

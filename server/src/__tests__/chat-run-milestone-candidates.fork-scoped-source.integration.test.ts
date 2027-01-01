// test-budget:allow-standalone-db: fork-only caught RED (paperclip#2008); chat-run-milestone-candidates.test.ts is an upstream file that fork cases may not extend
// Fork-only: the milestone candidate source applies the sweep's scope inside its fence and hands the
// outer query context values it extracted once, instead of the raw context and result documents.
// Each check compares the rewritten piece with the expression the pre-change query used, on real PostgreSQL.
import { createHash, randomUUID } from "node:crypto";
import { and, asc, gte, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, chatConversations, chatEndpoints, chatMessageLinks, companies, createDb, heartbeatRuns, issueComments, issues,
  toolApplications, toolConnections,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { chatMilestoneRunColumns, chatRunMilestoneSweepSource } from "../services/chat-run-milestone-candidates.js";
import { boundRunIssueIdSql } from "../services/run-task-binding.js";
import { chatRunMilestoneWork } from "../services/chat-run-milestone-work.js";
import { loadChatRunLifecycleMilestoneScopes } from "../services/chat-run-publications.js";

type Scope = { companyId: string; issueId?: string };

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("chat milestone candidate source: scope inside the fence, context read once", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("chat-milestone-scoped-source-");
    db = createDb(database.connectionString);
  }, 90_000);
  afterAll(async () => {
    await db?.$client.end({ timeout: 0 });
    await database?.cleanup();
  });

  async function chatCompany(label: string) {
    const companyId = randomUUID(), agentId = randomUUID(), otherAgentId = randomUUID();
    const applicationId = randomUUID(), connectionId = randomUUID(), endpointId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: label, issuePrefix: `F${companyId.slice(0, 6)}`.toUpperCase() });
    await db.insert(agents).values([
      { id: agentId, companyId, name: `${label} agent` },
      { id: otherAgentId, companyId, name: `${label} other agent` },
    ]);
    await db.insert(toolApplications).values({ id: applicationId, companyId, name: "Slack", type: "chat" });
    await db.insert(toolConnections).values({ id: connectionId, companyId, applicationId, name: "Slack", uid: connectionId, transport: "chat_sdk", connectionPurpose: "channel" });
    await db.insert(chatEndpoints).values({ id: endpointId, companyId, connectionId, provider: "slack", publicId: endpointId, assignedAgentId: agentId });
    return { companyId, agentId, otherAgentId, endpointId };
  }

  it("plans the milestone search only for a task with an open conversation in this company", async () => {
    const { companyId, endpointId } = await chatCompany("Hints");
    const issueId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Target" });
    const worker = chatRunMilestoneWork(db);
    const previous = db.$client.options.debug;
    let searches = 0;
    db.$client.options.debug = (_, query) => { if (query.includes("chat_milestone_runs")) searches++; };
    try {
      const entry = { companyId, issueId, id: `${companyId}:${issueId}`, dueAt: 0 };
      expect(await worker.check(entry)).toBeNull();
      expect(searches).toBe(0);
      await db.insert(chatConversations).values({ companyId, endpointId, issueId, externalConversationId: "hint",
        externalLabel: "Hint", state: "waiting" });
      await worker.check({ ...entry, companyId: randomUUID() });
      expect(searches).toBe(0);
      await worker.check(entry);
      expect(searches).toBe(1);
    } finally {
      db.$client.options.debug = previous;
    }
  });

  it("derives each context value as the stored row's direct expression, and scopes inside the fence", async () => {
    const since = new Date("2026-10-20T00:00:00.000Z");
    const a = await chatCompany("Scoped A"), b = await chatCompany("Scoped B");
    const issueId = randomUUID(), otherIssueId = randomUUID(), closedIssueId = randomUUID(), foreignIssueId = randomUUID();
    await db.insert(issues).values([
      { id: issueId, companyId: a.companyId, title: "Active" },
      { id: otherIssueId, companyId: a.companyId, title: "Other active" },
      { id: closedIssueId, companyId: a.companyId, title: "Closed" },
      { id: foreignIssueId, companyId: b.companyId, title: "Foreign" },
    ]);
    await db.insert(chatConversations).values([
      { companyId: a.companyId, endpointId: a.endpointId, issueId, externalConversationId: "a", externalLabel: "A", state: "waiting" },
      { companyId: a.companyId, endpointId: a.endpointId, issueId: otherIssueId, externalConversationId: "o", externalLabel: "O", state: "active" },
      { companyId: a.companyId, endpointId: a.endpointId, issueId: closedIssueId, externalConversationId: "c", externalLabel: "C", state: "completed" },
      { companyId: b.companyId, endpointId: b.endpointId, issueId: foreignIssueId, externalConversationId: "b", externalLabel: "B", state: "active" },
    ]);
    const commentId = randomUUID();
    // Context shapes the outer predicates branch on, including values that are not objects.
    const contexts: unknown[] = [
      { issueId, source: "chat:slack", wakeCommentId: commentId, wakeCommentIds: [commentId] },
      { issueId, source: "issue.interaction.respond", interactionId: randomUUID(), sourceRunId: randomUUID() },
      { issueId, source: "issue.monitor", commentId },
      { issueId, source: "native_status_decision", wakeCommentIds: { [commentId]: true } },
      { issueId, source: "connection_intent.resolved", wakeCommentIds: commentId, interactionId: 7 },
      { issueId: `  ${issueId}  `, source: { nested: true } },
      { issueId: " ", taskId: issueId, source: null },
      { issueId: otherIssueId, source: "chat:discord" },
      { issueId: closedIssueId, source: "chat:slack" },
      { issueId: issueId.toUpperCase(), source: "chat:slack" },
      null, "scalar", [{ issueId }], 42,
    ];
    const rows: Array<{ companyId: string; agentId: string; status: string; context: unknown; runIssueId?: string; updatedAt?: Date }> = [
      ...contexts.map(context => ({ companyId: a.companyId, agentId: a.agentId, status: "running", context })),
      { companyId: a.companyId, agentId: a.agentId, status: "succeeded", context: { source: "chat:slack" }, runIssueId: issueId },
      { companyId: a.companyId, agentId: a.agentId, status: "scheduled_retry", context: { issueId, source: "chat:slack" } },
      { companyId: a.companyId, agentId: a.otherAgentId, status: "running", context: { issueId, source: "chat:slack" } },
      { companyId: a.companyId, agentId: a.agentId, status: "running", context: { issueId }, updatedAt: new Date(since.getTime() - 1) },
      { companyId: b.companyId, agentId: b.agentId, status: "failed", context: { issueId: foreignIssueId, source: "chat:slack" } },
    ];
    // Historical row shapes must survive the insert-time binding trigger.
    await db.$client.unsafe("alter table heartbeat_runs disable trigger heartbeat_runs_set_scope_kind");
    try {
      for (const row of rows) {
        await db.$client.unsafe(`insert into heartbeat_runs
          (id, company_id, agent_id, status, scope_kind, issue_id, context_snapshot, updated_at)
          values ($1, $2, $3, $4, $5, $6, $7::jsonb, $8)`,
        [randomUUID(), row.companyId, row.agentId, row.status, row.runIssueId ? "issue" : "company", row.runIssueId ?? null,
          JSON.stringify(row.context), (row.updatedAt ?? since).toISOString()]);
      }
    } finally {
      await db.$client.unsafe("alter table heartbeat_runs enable trigger heartbeat_runs_set_scope_kind");
    }

    const fields = {
      id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId,
      status: heartbeatRuns.status, errorCode: heartbeatRuns.errorCode, updatedAt: heartbeatRuns.updatedAt,
      nativeIssueId: heartbeatRuns.nativeIssueId, issueId: heartbeatRuns.issueId,
    };
    // The pre-change query read these directly from the stored context.
    const direct = {
      boundIssueId: boundRunIssueIdSql(),
      contextSource: sql<string | null>`${heartbeatRuns.contextSnapshot} ->> 'source'`,
      contextInteractionId: sql<string | null>`${heartbeatRuns.contextSnapshot} ->> 'interactionId'`,
      contextSourceRunId: sql<string | null>`${heartbeatRuns.contextSnapshot} ->> 'sourceRunId'`,
    };
    // Oracle: the pre-change candidate set (window and open conversation), the outer
    // query's run-state and endpoint joins, and its scope filters, applied to the table.
    const oracle = (scope?: Scope) => db.select({ ...fields, ...direct }).from(heartbeatRuns).where(and(
      gte(heartbeatRuns.updatedAt, since),
      sql`${heartbeatRuns.status} in ('queued', 'running', 'succeeded', 'interrupted', 'failed', 'timed_out', 'cancelled')`,
      sql`exists (select 1 from ${chatConversations}
        inner join ${chatEndpoints} on ${chatEndpoints.companyId} = ${chatConversations.companyId}
          and ${chatEndpoints.id} = ${chatConversations.endpointId}
        where ${chatConversations.companyId} = ${heartbeatRuns.companyId}
          and ${chatConversations.issueId}::text = ${boundRunIssueIdSql()}
          and ${chatConversations.state} in ('active', 'waiting')
          and ${chatEndpoints.publicationMode} = 'automatic'
          and ${chatEndpoints.assignedAgentId} = ${heartbeatRuns.agentId})`,
      scope ? sql`${heartbeatRuns.companyId} = ${scope.companyId}` : undefined,
      scope?.issueId ? sql`${boundRunIssueIdSql()} = ${scope.issueId}` : undefined,
    )).orderBy(asc(heartbeatRuns.id));
    const { contextCommentIds: _commentIds, ...derived } = chatMilestoneRunColumns;
    const source = (scope?: Scope) => db.select({ ...fields, ...derived })
      .from(chatRunMilestoneSweepSource(since, scope)).orderBy(asc(heartbeatRuns.id));

    const all = await source();
    expect(all).toEqual(await oracle());
    // 9 runs of A on its two open tasks plus B's run; the closed task, the other agent,
    // the retry state, the old run and the unbound shapes are not candidates.
    expect(all).toHaveLength(10);
    for (const scope of [{ companyId: a.companyId }, { companyId: b.companyId }, { companyId: a.companyId, issueId },
      { companyId: a.companyId, issueId: otherIssueId }, { companyId: a.companyId, issueId: closedIssueId },
      { companyId: b.companyId, issueId }]) {
      expect(await source(scope)).toEqual(await oracle(scope));
    }
    expect(await source({ companyId: a.companyId, issueId })).toHaveLength(8);
    expect(await source({ companyId: b.companyId, issueId })).toEqual([]);
  });

  it("matches a run's waking comments as uuids exactly as the three text comparisons did", async () => {
    const company = await chatCompany("Comments");
    const issueId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId: company.companyId, title: "Comments" });
    await db.insert(chatConversations).values({ companyId: company.companyId, endpointId: company.endpointId, issueId,
      externalConversationId: "m", externalLabel: "M", state: "active" });
    const [x, y, z] = [randomUUID(), randomUUID(), randomUUID()];
    const contexts: unknown[] = [
      { wakeCommentId: x }, { commentId: x }, { wakeCommentIds: [x, y] }, { wakeCommentIds: { [x]: true, other: 1 } },
      { wakeCommentIds: x }, { wakeCommentIds: [[x]] }, { wakeCommentIds: [7, x.toUpperCase()] },
      { wakeCommentId: x.toUpperCase(), commentId: ` ${y}` }, { wakeCommentId: 12, commentId: { id: x } },
      { wakeCommentId: x, commentId: y, wakeCommentIds: [z] }, { wakeCommentIds: null }, { wakeCommentIds: "not-a-uuid" }, {},
    ];
    for (const context of contexts) {
      await db.insert(heartbeatRuns).values({ companyId: company.companyId, agentId: company.agentId, status: "running",
        contextSnapshot: { issueId, ...(context as object) } });
    }
    // Candidate link comment ids: each run's own, plus one no run names.
    const candidates = [x, y, z, randomUUID()];
    const source = db.select({ id: heartbeatRuns.id, ids: chatMilestoneRunColumns.contextCommentIds })
      .from(chatRunMilestoneSweepSource(new Date(0), { companyId: company.companyId }));
    const sourceIds = new Map((await source).map(row => [row.id, row.ids]));
    const direct = await db.$client.unsafe(`select run.id, candidate.id as comment_id,
        coalesce(candidate.id::text = (run.context_snapshot ->> 'wakeCommentId')
          or candidate.id::text = (run.context_snapshot ->> 'commentId')
          or (run.context_snapshot -> 'wakeCommentIds') ? candidate.id::text, false) as matched
      from heartbeat_runs run cross join unnest($1::uuid[]) as candidate(id)
      where run.company_id = $2 order by run.id, candidate.id`, [candidates, company.companyId]);
    expect(sourceIds.size).toBe(contexts.length);
    expect(direct).toHaveLength(contexts.length * candidates.length);
    for (const row of direct) {
      expect({ run: row.id, comment: row.comment_id, matched: (sourceIds.get(row.id) ?? []).includes(row.comment_id) })
        .toEqual({ run: row.id, comment: row.comment_id, matched: row.matched });
    }
    expect(direct.filter(row => row.matched)).toHaveLength(9);
  });

  it("decides an unpublished settled run on one result read exactly as the two pre-change conditions did", async () => {
    const results: unknown[] = [
      null, [1, 2], "scalar", {},
      { presentationDecision: {} },
      { presentationDecision: null },
      { presentationDecision: {}, nativeResult: { reportedWorkDisposition: "yielded" } },
      { presentationDecision: {}, nativeResult: { reportedWorkDisposition: "completed" }, acceptedResult: { reportedWorkDisposition: "yielded" } },
      { presentationDecision: {}, acceptedResult: { reportedWorkDisposition: "yielded" } },
      { presentationDecision: {}, semanticResult: { result: { reportedWorkDisposition: "yielded" } } },
      { presentationDecision: {}, semanticResult: { result: { reportedWorkDisposition: "done" } } },
      { nativeResult: { reportedWorkDisposition: "yielded" } },
    ];
    const company = await chatCompany("Results");
    const ids: string[] = [];
    for (const [index, resultJson] of results.entries()) {
      for (const status of ["succeeded", "failed"]) {
        const id = randomUUID();
        ids.push(id);
        await db.$client.unsafe(`insert into heartbeat_runs (id, company_id, agent_id, status, result_json, context_snapshot)
          values ($1, $2, $3, $4, $5::jsonb, $6::jsonb)`,
        [id, company.companyId, company.agentId, status, JSON.stringify(resultJson), JSON.stringify({ case: index })]);
      }
    }
    // Both forms, verbatim from the pre-change and the current query, for a run with no publication.
    const verdicts = await db.$client.unsafe(`select run.id,
        (case when true then (run.status <> 'succeeded' or run.result_json -> 'presentationDecision' is not null) else false end)
        and (case when true then (run.status <> 'succeeded' or coalesce(
          run.result_json->'nativeResult'->>'reportedWorkDisposition',
          run.result_json->'acceptedResult'->>'reportedWorkDisposition',
          run.result_json->'semanticResult'->'result'->>'reportedWorkDisposition', '') <> 'yielded') else false end) as before,
        case when true then (run.status <> 'succeeded' or coalesce((
          select (settled.result -> 'presentationDecision') is not null and coalesce(
            settled.result->'nativeResult'->>'reportedWorkDisposition',
            settled.result->'acceptedResult'->>'reportedWorkDisposition',
            settled.result->'semanticResult'->'result'->>'reportedWorkDisposition', '') <> 'yielded'
          from (select result_run.result_json || '{}'::jsonb as result from heartbeat_runs result_run
            where result_run.id = run.id offset 0) settled), false)) else false end as after
      from heartbeat_runs run where run.id = any($1::uuid[]) order by run.id`, [ids]);
    expect(verdicts).toHaveLength(results.length * 2);
    for (const row of verdicts) expect({ id: row.id, verdict: row.after }).toEqual({ id: row.id, verdict: row.before });
    expect(verdicts.filter(row => row.after).length).toBe(results.length + 4);
  });

  it("walks every scope shape through the real sweep and reports each page set", async () => {
    const company = await chatCompany("Sweep");
    const issueIds = [randomUUID(), randomUUID(), randomUUID()];
    await db.insert(issues).values(issueIds.map((id, index) => ({ id, companyId: company.companyId, title: `Sweep ${index}` })));
    const conversations = await db.insert(chatConversations).values(issueIds.map((issueId, index) => ({
      companyId: company.companyId, endpointId: company.endpointId, issueId, externalConversationId: `s${index}`, externalLabel: `S${index}`, state: "active",
    }))).returning();
    for (const [index, conversation] of conversations.entries()) {
      for (let run = 0; run < 3 + index; run++) {
        const commentId = randomUUID();
        await db.insert(issueComments).values({ id: commentId, companyId: company.companyId, issueId: conversation.issueId, body: "go", authorType: "user", authorUserId: "person" });
        await db.insert(chatMessageLinks).values({ companyId: company.companyId, endpointId: company.endpointId, conversationId: conversation.id, commentId, providerMessageId: commentId, direction: "inbound" });
        await db.insert(heartbeatRuns).values({ companyId: company.companyId, agentId: company.agentId, status: "running",
          contextSnapshot: { issueId: conversation.issueId, source: "chat:slack", wakeCommentId: commentId, transcript: "x".repeat(20_000) } });
      }
    }
    const shapes: Record<string, Scope> = {
      company: { companyId: company.companyId },
      task: { companyId: company.companyId, issueId: issueIds[1] },
    };
    const report: Record<string, { scopes: number; sha256: string }> = {};
    for (const [name, scope] of Object.entries(shapes)) {
      const scopes = await loadChatRunLifecycleMilestoneScopes(db, scope);
      const sorted = scopes.map(item => `${item.companyId}:${item.issueId}`).sort();
      report[name] = { scopes: sorted.length, sha256: createHash("sha256").update(sorted.join("\n")).digest("hex") };
    }
    console.log(`chat milestone sweep: ${JSON.stringify(report)}`);
    expect(report.company.scopes).toBe(3);
    expect(report.task.scopes).toBe(1);
  });
});

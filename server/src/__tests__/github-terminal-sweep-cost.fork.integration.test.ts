// test-budget:allow-standalone-db: isolate the sweep's run distribution and query planner statistics.
import { randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { expect, it } from "vitest";
import {
  agents, chatActions, chatConversations, chatDeliveries, createDb, heartbeatRuns, issues,
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, startEmbeddedPostgresTestDatabase,
} from "@paperclipai/db";
import { readGitHubResponseRuns } from "../services/chat-channels/github/response-run-state.js";
import { registerGitHubTerminalResponseWork } from "../services/chat-channels/github/terminal-response-work.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { seedGitHubReviewWait } from "./helpers/github-review-wait.js";

it("looks up each GitHub request by issue without walking the assigned agent's unrelated runs", async () => {
  const postgres = await startEmbeddedPostgresTestDatabase("github-sweep-");
  const db = createDb(postgres.connectionString, { prepare: true, maxConnections: 1 });
  try {
    const { companyId, agentId, endpointId, issueId: other } = await seedGitHubReviewWait(db);
    // Capture the company's real reconstruction page before seeding requests: nothing can be acknowledged.
    const requests = Array.from({ length: 32 }, () => ({ issueId: randomUUID(), conversationId: randomUUID(), deliveryId: randomUUID() }));
    type Statement = { query: string; params: unknown[] };
    const pages: Statement[] = [], batches: Statement[] = [];
    db.$client.options.debug = (_, query, params) => {
      if (!query.startsWith("select ")) return;
      if (query.includes("latest_issue_run") && params.includes(companyId)) pages.push({ query, params: [...params] });
      if (query.includes("latest_request_run")) batches.push({ query, params: [...params] });
    };
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
    try {
      const worker = registerGitHubTerminalResponseWork(db, coordinator, async () => {}, () => true);
      worker.invalidate(JSON.stringify({ companyId }));
      worker.invalidate(JSON.stringify({ companyId, deliveryId: requests[0]!.deliveryId }));
      worker.invalidate(JSON.stringify({ companyId, issueId: requests[0]!.issueId }));
      await worker.ready;
    } finally {
      await coordinator.stop();
    }
    expect(errors).toEqual([]);
    expect(pages).toHaveLength(3);
    const [page, targeted, byIssue] = pages as [Statement, Statement, Statement];
    const pinned = await db.execute<{ statement: string }>(sql`select statement from pg_prepared_statements
      where statement like 'select /* paperclip:prepare-pin:%' and statement like '%latest_issue_run%'`);
    expect(pinned.map(row => row.statement)).toEqual([byIssue.query]);

    // The serving schema can predate the ordered agent index installed by a later release.
    await db.execute(sql`create index if not exists heartbeat_runs_company_agent_created_id_idx
      on heartbeat_runs (company_id, agent_id, created_at desc, id desc)`);
    await db.insert(issues).values(requests.map(r => ({ companyId, id: r.issueId, title: "Review", status: "blocked" })));
    await db.insert(chatConversations).values(requests.map(r => ({ companyId, endpointId, id: r.conversationId,
      issueId: r.issueId, externalConversationId: r.conversationId, externalLabel: "Review" })));
    await db.insert(chatDeliveries).values(requests.map(r => ({ companyId, endpointId, id: r.deliveryId,
      conversationId: r.conversationId, providerEventId: r.deliveryId, deduplicationKey: r.deliveryId,
      eventKind: "message" as const, normalizedEvent: {} })));
    await db.insert(chatActions).values(requests.map(r => ({ companyId, endpointId, deliveryId: r.deliveryId,
      conversationId: r.conversationId, providerActionId: r.deliveryId, kind: "github_response_comment", status: "processed" })));
    // The endpoint's agent has a long history. The other agents have very little history.
    await db.execute(sql`insert into agents (company_id, name) select ${companyId}, 'Peer ' || n from generate_series(1, 1000) n`);
    await db.execute(sql`insert into heartbeat_runs (company_id, agent_id, status, context_snapshot)
      select company_id, id, 'succeeded', jsonb_build_object('issueId', ${other}::text) from agents where company_id = ${companyId}`);
    const unrelated = Array.from({ length: 200 }, () => randomUUID());
    await db.insert(issues).values(unrelated.map(id => ({ companyId, id, title: "Other task" })));
    await db.execute(sql`insert into heartbeat_runs (company_id, agent_id, status, context_snapshot)
      select ${companyId}, ${agentId}, 'succeeded', jsonb_build_object('issueId', (${sql.param(unrelated)}::text[])[1 + n % 200])
      from generate_series(1, 3732) n`);
    const issueId = requests[0]!.issueId, native = requests[1]!.issueId;
    const tied = new Date("2026-01-01T00:00:00Z"), newer = new Date("2026-01-02T00:00:00Z");
    const peer = randomUUID(), nativeRun = randomUUID();
    await db.insert(agents).values({ companyId, id: peer, name: "Other reviewer" });
    const [lower, higher] = [randomUUID(), randomUUID()].sort();
    await db.insert(heartbeatRuns).values([
      { companyId, agentId, id: lower, createdAt: tied, status: "failed", contextSnapshot: { issueId } },
      { companyId, agentId, id: higher, createdAt: tied, status: "succeeded", contextSnapshot: { issueId } },
      { companyId, agentId: peer, createdAt: newer, status: "failed", contextSnapshot: { issueId } },
      { companyId, agentId, id: nativeRun, createdAt: newer, status: "failed", nativeIssueId: native, contextSnapshot: { issueId } },
    ]);
    await db.execute(sql`analyze heartbeat_runs`);
    await db.execute(sql`analyze issues`);
    await db.execute(sql`analyze chat_actions`);
    await db.execute(sql`analyze chat_conversations`);
    await db.execute(sql`analyze chat_deliveries`);
    const read = ({ query, params }: Statement) => db.$client.unsafe(query, params as never[]).values();
    const rows = await read(page);
    expect(await read(targeted)).toEqual(rows.filter(values => values.includes(requests[0]!.deliveryId)));
    expect(await read(byIssue)).toEqual(rows.filter(values => values.includes(requests[0]!.issueId)));
    expect(rows).toHaveLength(requests.length);
    for (const r of requests) {
      const row = rows.find(values => values.includes(r.deliveryId));
      const version = r.issueId === issueId ? `${higher}:succeeded:` : r.issueId === native ? `${nativeRun}:failed:` : "none|";
      expect(row).toContainEqual(expect.stringContaining(`|${version}`));
    }
    const states = await readGitHubResponseRuns(db, requests.map(({ issueId, deliveryId }) => ({
      companyId, agentId, issueId, deliveryId, endpointId, sourceMessageId: null,
    })));
    expect(states.map(state => "latestRun" in state ? state.latestRun?.id : "forbidden"))
      .toEqual(requests.map((_, i) => i === 0 ? higher : i === 1 ? nativeRun : undefined));
    expect(batches).toHaveLength(1);
    type Plan = { "Relation Name"?: string; "Shared Hit Blocks": number; "Shared Read Blocks": number; Plans?: Plan[] };
    function runBuffers(node: Plan): number {
      if (node["Relation Name"] === "heartbeat_runs") return node["Shared Hit Blocks"] + node["Shared Read Blocks"];
      return (node.Plans ?? []).reduce((sum, child) => sum + runBuffers(child), 0);
    }
    // Even warm reads must not scale as requests multiplied by the agent's history.
    for (const { query, params } of [page, targeted, byIssue, batches[0]!]) {
      const [explain] = await db.$client.unsafe(`EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) ${query}`, params as never[]);
      const [{ Plan: plan }] = explain!["QUERY PLAN"] as [{ Plan: Plan }];
      expect.soft(runBuffers(plan)).toBeLessThan(query === targeted.query ? 1_000 : 10_000);
    }
  } finally {
    await db.$client.end();
    await postgres.cleanup();
  }
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

it("pins just the three first-page GitHub terminal response searches", async () => {
  const postgres = await startEmbeddedPostgresTestDatabase("github-response-pins-");
  const db = createDb(postgres.connectionString, { prepare: true, maxConnections: 1 });
  try {
    const { companyId, endpointId, conversationId, issueId } = await seedGitHubReviewWait(db);
    const issue = { companyId, issueId };
    const pull = { companyId, endpointId, repositoryId: "42", number: 7 };
    const pages: { query: string; params: unknown[] }[] = [];
    db.$client.options.debug = (_, query, params) => {
      if (query.startsWith("select ") && query.includes("latest_issue_run")) pages.push({ query, params: [...params] });
    };
    async function scan(scopes: object[]) {
      const errors: unknown[] = [];
      const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
      try {
        const worker = registerGitHubTerminalResponseWork(db, coordinator, async () => {}, () => true);
        for (const scope of scopes) worker.invalidate(JSON.stringify(scope));
        await worker.ready;
      } finally {
        await coordinator.stop();
      }
      expect(errors).toEqual([]);
    }

    // Exercise every subset of the six filters before there is anything to acknowledge.
    // Each pass also loads the unscoped page and accepts at most 24 more hints.
    let scopes: object[] = [{ companyId }];
    for (const filter of [{ issueId }, { conversationId }, { deliveryId: randomUUID() },
      { endpointId }, { repositoryId: "42" }, { number: 7 }]) {
      scopes = scopes.concat(scopes.map(scope => ({ ...scope, ...filter })));
    }
    for (let i = 0; i < scopes.length; i += 24) await scan(scopes.slice(i, i + 24));
    const shapes = new Set(pages.map(page => page.query));
    expect(shapes.size).toBe(65);

    // A full page forces both targeted searches through their cursor form, and
    // the due requests through the worker's single-action recheck.
    pages.length = 0;
    await db.execute(sql`update issues set status = 'blocked' where id = ${issueId}`);
    const deliveries = Array.from({ length: 100 }, () => randomUUID());
    await db.insert(chatDeliveries).values(deliveries.map(id => ({ id, companyId, endpointId, conversationId,
      providerEventId: id, deduplicationKey: id, eventKind: "message" as const, normalizedEvent: {} })));
    const actions = await db.insert(chatActions).values(deliveries.map(deliveryId => ({ companyId, endpointId,
      conversationId, deliveryId, providerActionId: deliveryId, kind: "github_response_comment", status: "processed" })))
      .returning({ id: chatActions.id });
    await scan([issue, pull]);
    const expected = new Set<string>();
    let cursors = 0;
    for (const { query, params } of pages) {
      shapes.add(query);
      if (query.includes('"chat_actions"."id" >')) cursors++;
      else if (params.includes(companyId) || actions.some(a => params.includes(a.id))) expected.add(query);
    }
    expect(cursors).toBe(3); // unscoped, issue, pull
    expect(expected.size).toBe(3); // issue, pull, action
    const marked = [...shapes].filter(query => query.includes("paperclip:prepare-pin:"));
    expect(marked).toHaveLength(3);
    for (const query of marked) {
      expect(expected.has(query)).toBe(true);
      expect(query.startsWith("select /* paperclip:prepare-pin:github.terminal-response-page */ ")).toBe(true);
    }
    const held = await db.$client.unsafe("select statement from pg_prepared_statements");
    expect(held.filter(row => expected.has(row.statement))).toHaveLength(3);
  } finally {
    await db.$client.end();
    await postgres.cleanup();
  }
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

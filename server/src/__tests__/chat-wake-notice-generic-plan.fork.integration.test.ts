import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agentWakeupRequests,
  agents,
  chatActions,
  chatConversations,
  chatDeliveries,
  chatEndpoints,
  chatExternalPrincipals,
  companies,
  createDb,
  issueComments,
  issues,
  toolApplications,
  toolConnections,
  type Db,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createInboundWakeNotices } from "../services/chat-channels/inbound/wakeup-notices.js";
import { inboundWakePublicationKey } from "../services/chat-inbound-wakeup-publications.js";

// The inbound wake-notice sweep runs as a prepared statement. Under a generic plan a bound `kind` (or `status`) can't
// prove a partial index's predicate, so every page and every scope discovery scans chat_actions. This suite runs the
// real statements the sweep sends under plan_cache_mode = force_generic_plan over a table that is mostly other kinds.

const support = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = support.supported ? describe : describe.skip;

type Captured = { sql: string; params: unknown[] };
type PlanNode = Record<string, unknown>;

const NOISE_ACTIONS = 20_000;
const NOISE_WAKEUPS = 5_000;
// A page of the partial index plus its heap rows; a scan of the noise table reads hundreds of blocks.
const CHAT_ACTIONS_BLOCK_BOUND = 120;

describeEmbeddedPostgres("inbound wake-notice sweep under generic plans", () => {
  let db: Db;
  let cleanup: () => Promise<void>;

  beforeAll(async () => {
    const tempDb = await startEmbeddedPostgresTestDatabase("paperclip-wake-notice-generic-plan-");
    db = createDb(tempDb.connectionString);
    cleanup = tempDb.cleanup;
  }, 60_000);

  afterAll(async () => {
    await cleanup?.();
  });

  async function seed() {
    const companyId = randomUUID();
    const agentId = randomUUID();
    const appId = randomUUID();
    const connectionId = randomUUID();
    const endpointId = randomUUID();
    const principalId = randomUUID();
    await db.insert(companies).values({
      id: companyId,
      name: `Wake Co ${companyId.slice(0, 8)}`,
      issuePrefix: `W${companyId.replace(/-/g, "").slice(0, 5).toUpperCase()}`,
    });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", adapterType: "claude_local" });
    await db.insert(toolApplications).values({ id: appId, companyId, name: "Slack Test", type: "mcp_http" });
    await db.insert(toolConnections).values({
      id: connectionId,
      companyId,
      applicationId: appId,
      uid: `uid-${connectionId.slice(0, 8)}`,
      name: "Slack Conn",
      transport: "rest_api",
    });
    await db.insert(chatEndpoints).values({
      id: endpointId,
      companyId,
      connectionId,
      provider: "slack",
      publicId: `pub-${endpointId.slice(0, 8)}`,
      assignedAgentId: agentId,
      status: "active",
    });
    await db.insert(chatExternalPrincipals).values({
      id: principalId,
      companyId,
      provider: "slack",
      providerAccountId: "T12345",
      externalId: "U12345",
      displayName: "Alice",
    });

    // One eligible inbound wakeup: a queued wake on an open task with a live conversation.
    const issueId = randomUUID();
    const conversationId = randomUUID();
    const deliveryId = randomUUID();
    const commentId = randomUUID();
    const actionId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Task", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(chatConversations).values({
      id: conversationId,
      companyId,
      endpointId,
      externalConversationId: `C-${conversationId.slice(0, 8)}`,
      externalThreadId: `thread-${conversationId.slice(0, 8)}`,
      externalLabel: "#general",
      issueId,
      state: "active",
      sessionGeneration: 1,
    });
    await db.insert(chatDeliveries).values({
      id: deliveryId,
      companyId,
      endpointId,
      conversationId,
      principalId,
      providerEventId: `evt-${deliveryId.slice(0, 8)}`,
      deduplicationKey: `dedup-${deliveryId.slice(0, 8)}`,
      eventKind: "message",
      state: "processed",
      normalizedEvent: {},
    });
    await db.insert(issueComments).values({ id: commentId, companyId, issueId, authorType: "user", authorUserId: "user-1", body: "hello" });
    await db.insert(chatActions).values({
      id: actionId,
      companyId,
      endpointId,
      deliveryId,
      conversationId,
      principalId,
      kind: "inbound_wakeup",
      providerActionId: `inbound_wakeup:${deliveryId}`,
      status: "processed",
      payload: {
        version: 1,
        issueId,
        agentId,
        commentId,
        sessionGeneration: 1,
        requestedByActorType: "user",
        requestedByActorId: "user-1",
      },
    });
    await db.insert(agentWakeupRequests).values({
      id: actionId,
      companyId,
      agentId,
      source: "on_demand",
      status: "deferred_issue_execution",
      payload: { issueId },
    });

    // History the sweep must not read: other kinds of chat action, and settled wakeups.
    await db.$client.unsafe(
      `insert into chat_actions (company_id, endpoint_id, kind, provider_action_id, status, payload, result)
       select $1::uuid, $2::uuid,
         case when g % 3 = 0 then 'github_response_comment' when g % 3 = 1 then 'slack_board_message' else 'github_review_check' end,
         'generic-noise-' || g, 'processed',
         jsonb_build_object('issueId', gen_random_uuid()::text, 'body', repeat('x', 200)),
         jsonb_build_object('final', true)
       from generate_series(1, ${NOISE_ACTIONS}) g`,
      [companyId, endpointId],
    );
    await db.$client.unsafe(
      `insert into agent_wakeup_requests (company_id, agent_id, source, status, payload)
       select $1::uuid, $2::uuid, 'on_demand', 'completed', jsonb_build_object('issueId', gen_random_uuid()::text)
       from generate_series(1, ${NOISE_WAKEUPS}) g`,
      [companyId, agentId],
    );
    await db.$client.unsafe(
      "analyze chat_actions, agent_wakeup_requests, issues, chat_conversations, chat_deliveries, chat_endpoints, chat_publications, issue_comments",
    );
    return { companyId, agentId, endpointId, conversationId, issueId, commentId, actionId };
  }

  async function captureChatActionSelects(fn: () => Promise<unknown>) {
    const captured: Captured[] = [];
    const previousDebug = db.$client.options.debug;
    db.$client.options.debug = (_connection: number, text: string, params: unknown[]) => {
      if (/^\s*(select|with)\b/i.test(text) && text.includes('"chat_actions"')) captured.push({ sql: text, params: [...params] });
    };
    try {
      await fn();
    } finally {
      db.$client.options.debug = previousDebug;
    }
    return captured;
  }

  const literal = (value: unknown) => {
    if (value === null || value === undefined) return "NULL";
    if (typeof value === "number") return String(value);
    const text = value instanceof Date ? value.toISOString() : String(value);
    return `'${text.replace(/'/g, "''")}'`;
  };

  /** EXPLAIN ANALYZE of the statement as a prepared statement, by default under a forced generic plan. */
  async function genericPlanChatActions(statement: Captured, planCacheMode = "force_generic_plan", smallMemory = false) {
    const name = `wake_notice_${randomUUID().replace(/-/g, "_")}`;
    const args = statement.params.length ? `(${statement.params.map(literal).join(", ")})` : "";
    const [row] = await db.$client.begin(async (tx) => {
      await tx.unsafe(`SET LOCAL plan_cache_mode = ${planCacheMode}`);
      if (smallMemory) await tx.unsafe("set local work_mem = '128kB'");
      await tx.unsafe(`PREPARE ${name} AS ${statement.sql}`);
      const plan = await tx.unsafe(`EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE ${name}${args}`);
      await tx.unsafe(`DEALLOCATE ${name}`);
      return plan;
    });
    const scans: string[] = [];
    let blocks = 0;
    let rows = 0;
    let ownerIndexProbes = 0;
    const plan = (row!["QUERY PLAN"] as Array<{ Plan: PlanNode }>)[0]!.Plan;
    const totalBlocks = Number(plan["Shared Hit Blocks"] ?? 0) + Number(plan["Shared Read Blocks"] ?? 0);
    const walk = (node: PlanNode) => {
      rows += Number(node["Actual Rows"] ?? 0) * Number(node["Actual Loops"] ?? 1);
      const index = String(node["Index Name"] ?? "");
      if (index === "agent_wakeup_requests_coalesced_owner_idx") ownerIndexProbes += Number(node["Actual Loops"]);
      if (node["Relation Name"] === "chat_actions" || index.startsWith("chat_actions_")) {
        scans.push(`${String(node["Node Type"] ?? "")}:${index}`);
        blocks += Number(node["Shared Hit Blocks"] ?? 0) + Number(node["Shared Read Blocks"] ?? 0);
      }
      for (const child of (node.Plans as PlanNode[] | undefined) ?? []) walk(child);
    };
    walk(plan);
    return { scans, blocks, totalBlocks, rows, ownerIndexProbes, tempWrites: Number(plan["Temp Written Blocks"]) };
  }

  // Soft, so one run reports every statement that misses its index.
  function expectIndexedPlan(result: { scans: string[]; blocks: number }, label: string, byId = false) {
    const plan = `${label}: ${result.scans.join(", ")}; ${result.blocks} blocks`;
    expect.soft(result.scans.length, plan).toBeGreaterThan(0);
    expect.soft(result.scans.filter((scan) => scan.startsWith("Seq Scan")), plan).toEqual([]);
    const expected = byId ? /:chat_actions_pkey$/ : /:chat_actions_(company_issue_kind|wake_notice_created)_idx$/;
    expect.soft(result.scans.some((scan) => expected.test(scan)), plan).toBe(true);
    expect.soft(result.blocks, plan).toBeLessThan(CHAT_ACTIONS_BLOCK_BOUND);
  }

  it("pages, discovers scopes and authorizes notices through chat_actions indexes under force_generic_plan", async () => {
    const s = await seed();
    // Make the completed receipts actual settled chat wakes. A company or
    // instance sweep should look up the open action, not visit all 5,000.
    await db.$client.unsafe(`
      insert into chat_actions (id, company_id, endpoint_id, delivery_id, conversation_id, principal_id,
        kind, provider_action_id, status, payload)
      select r.id, a.company_id, a.endpoint_id, a.delivery_id, a.conversation_id, a.principal_id,
        a.kind, 'history-' || r.id, a.status, a.payload || r.payload
      from chat_actions a join agent_wakeup_requests r on r.company_id = a.company_id
      where a.id = $1 and r.status = 'completed'`, [s.actionId]);
    await db.$client.unsafe("analyze chat_actions");
    const authorizationChange = new Error("authorization changed");
    const notices = createInboundWakeNotices(db, {
      authorizeInboundWakeup: (async () => {
        throw authorizationChange;
      }) as never,
      enqueueFailedChatRetryPublications: async () => 0,
      authorizeRetainedChatSourcePublication: async () => false,
      isExternalActionAuthorizationChange: (error) => error === authorizationChange,
      isShuttingDown: () => false,
    });

    // The global sweep's page (keyset order, no scope).
    const globalPage = (await captureChatActionSelects(() => notices.enqueueInboundWakeupPublications(50)))
      .find((statement) => statement.sql.includes("chat_notice_owner"));
    expect(globalPage).toBeDefined();
    // Scope discovery: the select distinct wrapper over the same candidate query, for one company.
    let scopes: Array<{ companyId: string; issueId: string | null }> = [];
    const scopeDiscovery = (await captureChatActionSelects(async () => {
      scopes = await notices.loadInboundWakeNoticeScopes({ companyId: s.companyId });
    })).find((statement) => /select distinct/i.test(statement.sql));
    expect(scopeDiscovery).toBeDefined();
    expect(scopes).toEqual([{ companyId: s.companyId, issueId: s.issueId }]);
    // One issue's page.
    const issuePage = (await captureChatActionSelects(() =>
      notices.reconcileInboundWakeNotices({ scope: { companyId: s.companyId, issueId: s.issueId }, limit: 50 })))
      .find((statement) => statement.sql.includes("chat_notice_owner"));
    expect(issuePage).toBeDefined();
    // Publication authorization: the issue's inbound action for the notice's comment.
    const publication = {
      id: randomUUID(),
      companyId: s.companyId,
      endpointId: s.endpointId,
      conversationId: s.conversationId,
      issueId: s.issueId,
      commentId: s.commentId,
      idempotencyKey: inboundWakePublicationKey(s.actionId, "queued", s.endpointId, s.conversationId),
    } as never;
    const authorization = (await captureChatActionSelects(() =>
      db.transaction((tx) => notices.authorizeInboundWakePublication(tx, publication))))
      .find((statement) => statement.sql.includes("'commentId'"));
    expect(authorization).toBeDefined();

    for (const mode of ["force_generic_plan", "force_custom_plan"]) {
      for (const statement of [globalPage!, scopeDiscovery!]) {
        const plan = await genericPlanChatActions(statement, mode);
        expectIndexedPlan(plan, mode, true);
        expect(plan.ownerIndexProbes, mode).toBeGreaterThan(0);
        expect(plan.totalBlocks, mode).toBeLessThan(300);
      }
    }
    expectIndexedPlan(await genericPlanChatActions(issuePage!), "issue page");
    expectIndexedPlan(await genericPlanChatActions(authorization!), "publication authorization");
  }, 60_000);

  it("discovers coalesced actions even when the owner names a different task", async () => {
    const { companyId, agentId, issueId, actionId } = await seed();
    const owner = randomUUID();
    await db.insert(agentWakeupRequests).values({
      id: owner, companyId, agentId, source: "on_demand", status: "deferred_issue_execution", payload: { issueId: randomUUID() },
    });
    await db.update(agentWakeupRequests).set({ status: "coalesced", payload: { issueId, coalescedIntoWakeupRequestId: owner } })
      .where(eq(agentWakeupRequests.id, actionId));
    const notices = candidateNotices();
    const scope = { companyId, issueId };
    expect(await notices.loadInboundWakeNoticeScopes({ companyId })).toEqual([scope]);
    expect(await notices.loadInboundWakeNoticeScopes()).toContainEqual(scope);
    expect((await notices.reconcileInboundWakeNotices({ scope, limit: 1 })).nextCursor?.id).toBe(actionId);
  });

  const BUSY = { tasks: 200, conversations: 300, wakes: 400, endpointActions: 8_000 };
  // Rows handed on by all steps of the plan, and pages read. With the wakes read once: about 0.1 million rows and
  // 0.07 million pages. With them read again for each joined row: over 7 million rows and 5 million pages.
  const BUSY_ROW_BOUND = 400_000;
  const BUSY_BLOCK_BOUND = 300_000;
  const CONVERSATION_INDEX = "chat_actions_wake_by_conversation_test_idx";

  /**
   * One agent and one endpoint with many tasks, conversations and actions. The wakes are a fixed, mixed-up set:
   * waiting, cancelled, failed, skipped, folded into another wake, silently settled, with a removed comment, with a
   * queue notice that is still visible or already followed up, an older session generation, and task ids that are
   * in capitals, malformed or another task's.
   */
  async function seedBusyEndpoint() {
    const { companyId, endpointId } = await seed();
    const [endpoint] = await db.select().from(chatEndpoints).where(eq(chatEndpoints.id, endpointId));
    const [principal] = await db.select().from(chatExternalPrincipals).where(eq(chatExternalPrincipals.companyId, companyId));
    const agentId = endpoint!.assignedAgentId;
    const ids = [companyId, endpointId, agentId, principal!.id];
    // Each kind of row has its own id prefix within the company, so rows can refer to each other by number.
    const key = (kind: string, n: string) => `md5($1::uuid::text || '${kind}' || (${n})::text)::uuid`;
    const wake = `(select g, conversation, 1 + (conversation - 1) % ${BUSY.tasks} as task, g * 37 % 100 as fate, g * 53 % 100 as extra
      from (select g, 1 + g * 7919 % ${BUSY.conversations} as conversation from generate_series(1, ${BUSY.wakes}) g) w) w`;
    const owner = `case when extra < 6 and g > 1 then ${key("wake", "g - 1")} else ${key("wake", "g")} end`;
    await db.$client.begin(async (tx) => {
      const run = (text: string) => tx.unsafe(
        `with ids as (select $1::uuid, $2::uuid, $3::uuid, $4::uuid) ${text}`, ids);
      await run(`insert into issues (id, company_id, title, status, assignee_agent_id)
        select ${key("task", "g")}, $1::uuid, 'Busy ' || g,
          (array['in_progress', 'todo', 'in_review', 'blocked', 'done', 'backlog', 'cancelled'])[1 + g % 7], $3::uuid
        from generate_series(1, ${BUSY.tasks}) g`);
      await run(`insert into chat_conversations (id, company_id, endpoint_id, external_conversation_id, external_label, issue_id, state, session_generation)
        select ${key("conversation", "g")}, $1::uuid, $2::uuid, 'busy-' || g, 'busy', ${key("task", `1 + (g - 1) % ${BUSY.tasks}`)},
          case when g % 17 = 0 then 'completed' when g % 5 = 0 then 'active' else 'waiting' end, 1 + (g % 50 = 0)::int
        from generate_series(1, ${BUSY.conversations}) g`);
      await run(`insert into chat_deliveries (id, company_id, endpoint_id, conversation_id, principal_id, provider_event_id, deduplication_key, event_kind, state, normalized_event)
        select ${key("delivery", "g")}, $1::uuid, $2::uuid, ${key("conversation", "conversation")}, $4::uuid, 'busy-' || g, 'busy-' || g, 'message',
          case when g % 97 = 0 then 'failed' else 'processed' end, '{}'::jsonb from ${wake}`);
      await run(`insert into issue_comments (id, company_id, issue_id, author_type, author_user_id, body, deleted_at)
        select ${key("comment", "g")}, $1::uuid, ${key("task", "task")}, 'user', 'user-1', 'hello', case when g % 9 = 0 then now() end from ${wake}`);
      await run(`insert into chat_actions (id, company_id, endpoint_id, delivery_id, conversation_id, principal_id, kind, provider_action_id, status, created_at, payload)
        select ${key("wake", "g")}, $1::uuid, $2::uuid, ${key("delivery", "g")}, ${key("conversation", "conversation")},
          case when g % 89 = 0 then null else $4::uuid end, 'inbound_wakeup', 'busy-wake-' || g,
          case when g % 83 = 0 then 'issued' when g % 41 = 0 then 'failed' else 'processed' end, now() - (g * interval '1 minute'),
          jsonb_build_object('version', 1, 'agentId', $3::uuid, 'commentId', ${key("comment", "g")},
            'issueId', case when g % 43 = 0 then upper(${key("task", "task")}::text) when g % 47 = 0 then 'not-a-uuid'
              when g % 53 = 0 then replace(${key("task", "task")}::text, '-', '')
              when g % 59 = 0 then ${key("task", `1 + task % ${BUSY.tasks}`)}::text else ${key("task", "task")}::text end,
            'sessionGeneration', case when g % 61 = 0 then 9 else 1 + (conversation % 50 = 0)::int end,
            'requestedByActorType', 'user', 'requestedByActorId', 'user-1') from ${wake}`);
      await run(`insert into agent_wakeup_requests (id, company_id, agent_id, source, run_id, status, payload)
        select ${key("wake", "g")}, $1::uuid, $3::uuid, 'on_demand', case when fate < 50 then gen_random_uuid() end,
          case when fate < 50 then 'completed' when fate < 75 then 'deferred_issue_execution' when fate < 84 then 'cancelled'
            when fate < 92 then 'failed' else 'skipped' end,
          jsonb_build_object('issueId', ${key("task", "task")})
            || case when extra < 6 and g > 1 then jsonb_build_object('coalescedIntoWakeupRequestId', ${key("wake", "g - 1")}) else '{}'::jsonb end
            || case when extra > 96 then '{"silentSettlement": true}'::jsonb else '{}'::jsonb end from ${wake}`);
      // Include visible notices for removed comments, even after a run or a prior not_started.
      const queued = `wake:' || ${owner} || ':queued:' || $2::uuid || ':' || ${key("conversation", "conversation")}`;
      await run(`insert into chat_publications (id, company_id, endpoint_id, conversation_id, issue_id, comment_id, idempotency_key, state, provider_message_id, payload)
        select ${key("notice", "g")}, $1::uuid, $2::uuid, ${key("conversation", "conversation")}, ${key("task", "task")}, ${key("comment", "g")},
          '${queued}, 'published', 'notice-' || g, '{"text": "Queued"}'::jsonb from ${wake}
        where (fate >= 50 and g % 3 <> 0) or g % 9 = 0 on conflict do nothing`);
      await run(`insert into chat_message_links (company_id, endpoint_id, conversation_id, publication_id, provider_message_id, direction)
        select p.company_id, p.endpoint_id, p.conversation_id, p.id, p.provider_message_id, 'outbound' from chat_publications p
        where p.company_id = $1::uuid and p.provider_message_id like 'notice-%' and p.provider_message_id not like '%7'`);
      await run(`insert into chat_publications (company_id, endpoint_id, conversation_id, issue_id, comment_id, idempotency_key, state, payload)
        select p.company_id, p.endpoint_id, p.conversation_id, p.issue_id, p.comment_id, replace(p.idempotency_key, ':queued:', ':not_started:'), 'published', p.payload
        from chat_publications p where p.company_id = $1::uuid and p.provider_message_id like 'notice-%4'`);
      await run(`insert into chat_actions (company_id, endpoint_id, kind, provider_action_id, status, payload, result)
        select $1::uuid, $2::uuid, case when g % 5 = 0 then 'github_review_check' else 'github_webhook_ingress' end, 'busy-noise-' || g, 'processed',
          jsonb_build_object('body', repeat('x', 200)), '{"final": true}'::jsonb from generate_series(1, ${BUSY.endpointActions}) g`);
    });
    await db.$client.unsafe(
      "analyze chat_actions, agent_wakeup_requests, issues, chat_conversations, chat_deliveries, chat_endpoints, chat_publications, chat_message_links, issue_comments",
    );
    return { companyId, endpointId };
  }

  function candidateNotices() {
    const refused = new Error("refused");
    return createInboundWakeNotices(db, {
      authorizeInboundWakeup: (async () => { throw refused; }) as never,
      enqueueFailedChatRetryPublications: async () => 0,
      authorizeRetainedChatSourcePublication: async () => false,
      isExternalActionAuthorizationChange: (error) => error === refused,
      isShuttingDown: () => false,
    });
  }

  it("bounds work at a busy endpoint, whatever the plan, and finds the same notices", async () => {
    const { companyId } = await seedBusyEndpoint();
    const notices = candidateNotices();
    const statements: Record<string, Captured> = {};
    const capture = async (name: string, run: () => Promise<unknown>) => {
      statements[name] = (await captureChatActionSelects(run)).find((statement) => statement.sql.includes("chat_notice_owner"))!;
      expect(statements[name], name).toBeDefined();
    };
    await capture("every company", () => notices.loadInboundWakeNoticeScopes());
    await capture("one company", () => notices.loadInboundWakeNoticeScopes({ companyId }));
    await capture("a page", () => notices.enqueueInboundWakeupPublications(200));

    // At this scale the matched notices fit in memory but a spool of all historical wakes does not.
    const discovery = await genericPlanChatActions(statements["one company"]!, "force_custom_plan", true);
    expect(discovery.tempWrites).toBe(0);

    // An index by conversation changes which joins look cheap. The work may not depend on it, nor on the kind of plan.
    for (const index of [false, true]) {
      if (index) {
        await db.$client.unsafe(`create index ${CONVERSATION_INDEX} on chat_actions using btree (conversation_id)
          where kind = 'inbound_wakeup' and status in ('processed', 'failed')`);
        await db.$client.unsafe("analyze chat_actions");
      }
      for (const mode of ["force_generic_plan", "force_custom_plan"]) {
        for (const [name, statement] of Object.entries(statements)) {
          const result = await genericPlanChatActions(statement, mode);
          const label = `${name}, ${mode}, index by conversation ${index}: ${result.scans.join(", ")}`;
          expect.soft(result.rows, `rows: ${label}`).toBeLessThan(BUSY_ROW_BOUND);
          expect.soft(result.totalBlocks, `blocks: ${label}`).toBeLessThan(BUSY_BLOCK_BOUND);
        }
      }
    }

    // Removing the owner filter must leave the exact same scopes and ordered page.
    for (const [name, statement] of Object.entries(statements)) {
      const direct = statement.sql.replace(/\(\s*with notice_owners [\s\S]*? wake offset 0\) "chat_actions"/, '"chat_actions"');
      expect.soft(direct, name).not.toBe(statement.sql);
      const rows = async (text: string) => db.$client.begin(async (tx) => {
        await tx.unsafe("set local enable_nestloop = off");
        // The narrower inner read repeats the company, so its parameters are written out.
        const written = text.replace(/\$(\d+)/g, (_match, position) => literal(statement.params[Number(position) - 1]));
        const result = (await tx.unsafe(written)).map((row) => JSON.stringify(row));
        return name === "a page" ? result : result.sort();
      });
      const found = await rows(statement.sql);
      expect(found.length, name).toBeGreaterThan(20);
      expect(found, name).toEqual(await rows(direct));
    }
  }, 120_000);
});

import { randomUUID } from "node:crypto";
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
    return { companyId, endpointId, conversationId, issueId, commentId, actionId };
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

  /** EXPLAIN ANALYZE of the statement as a prepared statement under a forced generic plan. */
  async function genericPlanChatActions(statement: Captured) {
    const name = `wake_notice_${randomUUID().replace(/-/g, "_")}`;
    const args = statement.params.length ? `(${statement.params.map(literal).join(", ")})` : "";
    const [row] = await db.$client.begin(async (tx) => {
      await tx.unsafe("SET LOCAL plan_cache_mode = force_generic_plan");
      await tx.unsafe(`PREPARE ${name} AS ${statement.sql}`);
      const plan = await tx.unsafe(`EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE ${name}${args}`);
      await tx.unsafe(`DEALLOCATE ${name}`);
      return plan;
    });
    const scans: string[] = [];
    let blocks = 0;
    const walk = (node: PlanNode) => {
      const index = String(node["Index Name"] ?? "");
      if (node["Relation Name"] === "chat_actions" || index.startsWith("chat_actions_")) {
        scans.push(`${String(node["Node Type"] ?? "")}:${index}`);
        blocks += Number(node["Shared Hit Blocks"] ?? 0) + Number(node["Shared Read Blocks"] ?? 0);
      }
      for (const child of (node.Plans as PlanNode[] | undefined) ?? []) walk(child);
    };
    walk((row!["QUERY PLAN"] as Array<{ Plan: PlanNode }>)[0]!.Plan);
    return { scans, blocks };
  }

  // Soft, so one run reports every statement that misses its index.
  function expectPartialIndexPlan(result: { scans: string[]; blocks: number }, label: string) {
    const plan = `${label}: ${result.scans.join(", ")}; ${result.blocks} blocks`;
    expect.soft(result.scans.length, plan).toBeGreaterThan(0);
    expect.soft(result.scans.filter((scan) => scan.startsWith("Seq Scan")), plan).toEqual([]);
    expect.soft(result.scans.some((scan) => /:chat_actions_(company_issue_kind|wake_notice_created)_idx$/.test(scan)), plan).toBe(true);
    expect.soft(result.blocks, plan).toBeLessThan(CHAT_ACTIONS_BLOCK_BOUND);
  }

  it("pages, discovers scopes and authorizes notices through chat_actions partial indexes under force_generic_plan", async () => {
    const s = await seed();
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

    expectPartialIndexPlan(await genericPlanChatActions(globalPage!), "global page");
    expectPartialIndexPlan(await genericPlanChatActions(scopeDiscovery!), "scope discovery");
    expectPartialIndexPlan(await genericPlanChatActions(issuePage!), "issue page");
    expectPartialIndexPlan(await genericPlanChatActions(authorization!), "publication authorization");
  }, 60_000);
});

import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { and, asc, eq, inArray, isNull, or, sql } from "drizzle-orm";
import { alias } from "drizzle-orm/pg-core";
import {
  agentWakeupRequests,
  agents,
  chatActions,
  chatConversations,
  chatDeliveries,
  chatEndpoints,
  chatExternalPrincipals,
  chatMessageLinks,
  chatPublications,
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
import { chatInboundWakeNoticeWork } from "../services/chat-inbound-wake-notice-work.js";
import { inboundWakePublicationKey } from "../services/chat-inbound-wakeup-publications.js";
import { SILENT_CHAT_WAKE_SETTLEMENT_KEY } from "../services/durable-chat-wakeup.js";

// Fork: the discovery sweep is driven by chat_actions_wake_notice_created_idx and
// bounded by a keyset page. This suite seeds one endpoint with many tasks,
// conversations and endpoint actions, checks candidate-row parity with the base-A
// statement, and asserts the generic plan for the discovery statement.

const support = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = support.supported ? describe : describe.skip;

type Captured = { sql: string; params: unknown[] };
type TestEntry = { id: string; companyId: string; issueId: string };

const GENERATED_TASKS = 400;
const ENDPOINT_ACTIONS = 20_000;

/** Base A's candidate query, kept as a row-parity oracle. */
async function legacyCandidateRows(db: Db, companyId: string, limit = 200) {
  const owner = alias(agentWakeupRequests, "chat_notice_owner");
  const payloadUuid = (value: ReturnType<typeof sql>) =>
    sql<string>`(case when ${value} ~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$' then (${value})::uuid end)`;
  const payloadIssueId = payloadUuid(sql`${chatActions.payload}->>'issueId'`);
  const payloadAgentId = payloadUuid(sql`${chatActions.payload}->>'agentId'`);
  const payloadCommentId = payloadUuid(sql`${chatActions.payload}->>'commentId'`);
  const coalescedOwnerId = sql`${agentWakeupRequests.payload}->>'coalescedIntoWakeupRequestId'`;
  const removedCommentState = db
    .select({ ok: sql<boolean>`true`.as("notice_source_removed") })
    .from(issueComments)
    .where(
      and(
        sql`${issueComments.companyId} = "chat_actions"."company_id"`,
        sql`${issueComments.issueId} = ${payloadIssueId}`,
        sql`${issueComments.id} = ${payloadCommentId}`,
        sql`${issueComments.deletedAt} is not null`,
      ),
    )
    .limit(1)
    .as("chat_notice_removed_comment");
  const visibleQueueState = db
    .select({ ok: sql<boolean>`true`.as("notice_has_visible_queue") })
    .from(chatPublications)
    .innerJoin(
      chatMessageLinks,
      and(
        eq(chatMessageLinks.publicationId, chatPublications.id),
        eq(chatMessageLinks.companyId, chatPublications.companyId),
        eq(chatMessageLinks.endpointId, chatPublications.endpointId),
        eq(chatMessageLinks.conversationId, chatPublications.conversationId),
        eq(chatMessageLinks.providerMessageId, chatPublications.providerMessageId),
        eq(chatMessageLinks.direction, "outbound"),
        isNull(chatMessageLinks.commentId),
      ),
    )
    .where(
      and(
        sql`${chatPublications.companyId} = "chat_actions"."company_id"`,
        sql`${chatPublications.commentId} = ${payloadCommentId}`,
        eq(chatPublications.state, "published"),
        sql`${chatPublications.idempotencyKey} = 'wake:' || "chat_notice_owner"."id"::text || ':queued:' || "chat_actions"."endpoint_id"::text || ':' || "chat_actions"."conversation_id"::text`,
      ),
    )
    .limit(1)
    .as("chat_notice_visible_queue");
  const noticeSourceRemoved = sql<boolean>`coalesce(${removedCommentState.ok}, false)`;
  const noticeHasVisibleQueue = sql<boolean>`coalesce(${visibleQueueState.ok}, false)`;
  return db
    .select({ action: chatActions, issueId: payloadIssueId.as("notice_issue_id") })
    .from(chatActions)
    .innerJoin(agentWakeupRequests, eq(agentWakeupRequests.id, chatActions.id))
    .innerJoin(
      owner,
      sql`${owner.id} = case when ${coalescedOwnerId} is null then ${agentWakeupRequests.id} else ${payloadUuid(coalescedOwnerId)} end`,
    )
    .innerJoin(issues, and(eq(issues.companyId, chatActions.companyId), eq(issues.id, payloadIssueId)))
    .innerJoin(chatEndpoints, and(eq(chatEndpoints.companyId, chatActions.companyId), eq(chatEndpoints.id, chatActions.endpointId)))
    .innerJoin(chatConversations, and(eq(chatConversations.companyId, chatActions.companyId), eq(chatConversations.id, chatActions.conversationId)))
    .innerJoin(chatDeliveries, and(eq(chatDeliveries.companyId, chatActions.companyId), eq(chatDeliveries.id, chatActions.deliveryId)))
    .leftJoinLateral(removedCommentState, sql`true`)
    .leftJoinLateral(visibleQueueState, sql`true`)
    .where(
      and(
        sql`${chatActions.kind} = 'inbound_wakeup'`,
        sql`${chatActions.payload}->>'version' = '1'`,
        sql`${chatActions.principalId} is not null`,
        sql`${payloadIssueId} is not null`,
        sql`${payloadAgentId} is not null`,
        eq(chatActions.companyId, companyId),
        sql`${chatActions.status} in ('processed', 'failed')`,
        eq(issues.assigneeAgentId, payloadAgentId),
        sql`(${noticeHasVisibleQueue} or ${issues.status} not in ('backlog', 'done', 'cancelled'))`,
        eq(chatEndpoints.assignedAgentId, payloadAgentId),
        inArray(chatEndpoints.status, ["verifying", "active"]),
        eq(chatConversations.endpointId, chatActions.endpointId),
        eq(chatConversations.issueId, issues.id),
        sql`${chatConversations.sessionGeneration}::text = ${chatActions.payload}->>'sessionGeneration'`,
        inArray(chatConversations.state, ["active", "waiting"]),
        eq(chatDeliveries.state, "processed"),
        eq(owner.companyId, chatActions.companyId),
        sql`${owner.payload}->>${SILENT_CHAT_WAKE_SETTLEMENT_KEY} is distinct from 'true'`,
        sql`${agentWakeupRequests.payload}->>${SILENT_CHAT_WAKE_SETTLEMENT_KEY} is distinct from 'true'`,
        or(
          and(
            isNull(owner.runId),
            inArray(owner.status, ["deferred_issue_execution", "cancelled", "failed", "skipped"]),
          ),
          and(noticeSourceRemoved, noticeHasVisibleQueue),
        ),
        sql`(( ${owner.status} = 'deferred_issue_execution'
          and ${agentWakeupRequests.status} not in ('cancelled','failed','skipped') and not (${noticeSourceRemoved}))
          or ${noticeHasVisibleQueue})`,
        sql`not exists (select 1 from chat_publications notice
          where notice.company_id = ${chatActions.companyId}
            and notice.idempotency_key = 'wake:' || ${owner.id}::text || ':' ||
              (case when ${noticeSourceRemoved} then 'removed' when ${owner.status} = 'deferred_issue_execution'
                and ${agentWakeupRequests.status} not in ('cancelled','failed','skipped')
                then 'queued' else 'not_started' end) || ':' ||
              ${chatActions.endpointId}::text || ':' || ${chatActions.conversationId}::text)`,
      ),
    )
    .orderBy(asc(chatActions.createdAt), asc(chatActions.id))
    .limit(limit);
}

describeEmbeddedPostgres("inbound wake-notice discovery under a generic plan", () => {
  let db: Db;
  let cleanup: () => Promise<void>;

  beforeAll(async () => {
    const tempDb = await startEmbeddedPostgresTestDatabase("paperclip-wake-notice-discovery-");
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

    const mix: Array<{ kind: string; issueId: string; actionId: string; conversationId: string }> = [];
    for (const [index, kind] of ["qualifying", "published", "removed", "silent"].entries()) {
      const issueId = randomUUID();
      const conversationId = randomUUID();
      const deliveryId = randomUUID();
      const commentId = randomUUID();
      const actionId = randomUUID();
      const createdAt = new Date(Date.now() - 3_600_000 + index * 1000);
      await db.insert(issues).values({ id: issueId, companyId, title: `${kind} task`, status: "in_progress", assigneeAgentId: agentId });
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
      await db.insert(issueComments).values({
        id: commentId,
        companyId,
        issueId,
        authorType: "user",
        authorUserId: "user-1",
        body: "hello",
        ...(kind === "removed" ? { deletedAt: new Date() } : {}),
      });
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
        createdAt,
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
        payload: {
          issueId,
          ...(kind === "silent" ? { [SILENT_CHAT_WAKE_SETTLEMENT_KEY]: true } : {}),
        },
      });
      if (kind === "published") {
        await db.insert(chatPublications).values({
          id: randomUUID(),
          companyId,
          endpointId,
          conversationId,
          issueId,
          commentId,
          idempotencyKey: inboundWakePublicationKey(actionId, "queued", endpointId, conversationId),
          state: "published",
          providerMessageId: `msg-${actionId.slice(0, 8)}`,
          payload: { text: "Queued" },
        });
      }
      mix.push({ kind, issueId, actionId, conversationId });
    }

    // One endpoint with many tasks, conversations and endpoint actions.
    await db.$client.unsafe(
      `insert into issues (id, company_id, title, status, assignee_agent_id)
       select gen_random_uuid(), $1::uuid, 'Batch ' || g, 'in_progress', $2::uuid
       from generate_series(1, ${GENERATED_TASKS}) g`,
      [companyId, agentId],
    );
    await db.$client.unsafe(
      `insert into chat_conversations (id, company_id, endpoint_id, external_conversation_id, external_thread_id, external_label, issue_id, state, session_generation)
       select gen_random_uuid(), $1::uuid, $2::uuid, 'C-' || i.id, 'thread-' || i.id, '#general', i.id, 'active', 1
       from issues i where i.company_id = $1::uuid and i.title like 'Batch %'`,
      [companyId, endpointId],
    );
    await db.$client.unsafe(
      `insert into chat_deliveries (id, company_id, endpoint_id, conversation_id, principal_id, provider_event_id, deduplication_key, event_kind, state, normalized_event)
       select gen_random_uuid(), $1::uuid, $2::uuid, c.id, $3::uuid, 'evt-' || c.id, 'dedup-' || c.id, 'message', 'processed', '{}'::jsonb
       from chat_conversations c where c.company_id = $1::uuid and c.external_conversation_id like 'C-%'`,
      [companyId, endpointId, principalId],
    );
    await db.$client.unsafe(
      `insert into issue_comments (id, company_id, issue_id, author_type, author_user_id, body)
       select gen_random_uuid(), i.company_id, i.id, 'user', 'user-1', 'hello'
       from issues i where i.company_id = $1::uuid and i.title like 'Batch %'`,
      [companyId],
    );
    await db.$client.unsafe(
      `insert into chat_actions (id, company_id, endpoint_id, delivery_id, conversation_id, principal_id, kind, provider_action_id, status, payload, created_at)
       select gen_random_uuid(), i.company_id, $2::uuid, d.id, c.id, $3::uuid, 'inbound_wakeup', 'iw-' || i.id, 'processed',
         jsonb_build_object('version','1','issueId',i.id::text,'agentId',i.assignee_agent_id::text,'commentId',ic.id::text,'sessionGeneration',c.session_generation,'requestedByActorType','user','requestedByActorId','user-1'),
         now() + (g * interval '1 second')
       from (select i.*, row_number() over (order by i.id) g from issues i where i.company_id = $1::uuid and i.title like 'Batch %') i
       join chat_conversations c on c.company_id = i.company_id and c.issue_id = i.id
       join chat_deliveries d on d.company_id = c.company_id and d.conversation_id = c.id
       join issue_comments ic on ic.company_id = i.company_id and ic.issue_id = i.id
       where i.company_id = $1::uuid`,
      [companyId, endpointId, principalId],
    );
    await db.$client.unsafe(
      `insert into agent_wakeup_requests (id, company_id, agent_id, source, status, payload)
       select ca.id, ca.company_id, $2::uuid, 'on_demand', 'deferred_issue_execution', jsonb_build_object('issueId', ca.payload->>'issueId')
       from chat_actions ca
       where ca.company_id = $1::uuid and ca.kind = 'inbound_wakeup'
         and not exists (select 1 from agent_wakeup_requests awr where awr.id = ca.id)`,
      [companyId, agentId],
    );
    await db.$client.unsafe(
      `insert into chat_actions (company_id, endpoint_id, kind, provider_action_id, status, payload, result)
       select $1::uuid, $2::uuid,
         case when g % 3 = 0 then 'github_response_comment' when g % 3 = 1 then 'slack_board_message' else 'github_review_check' end,
         'endpoint-noise-' || g, 'processed',
         jsonb_build_object('issueId', gen_random_uuid()::text, 'body', repeat('x', 200)),
         jsonb_build_object('final', true)
       from generate_series(1, ${ENDPOINT_ACTIONS}) g`,
      [companyId, endpointId],
    );
    await db.$client.unsafe(
      "analyze chat_actions, agent_wakeup_requests, issues, chat_conversations, chat_deliveries, chat_endpoints, chat_publications, issue_comments",
    );
    return { companyId, mix };
  }

  async function captureChatActionSelects(fn: () => Promise<unknown>) {
    const captured: Captured[] = [];
    const previousDebug = db.$client.options.debug;
    db.$client.options.debug = (_connection: number, text: string, params: unknown[]) => {
      if (/^\s*(select|with)\b/i.test(text) && text.includes('"chat_actions"') && text.includes('"chat_notice_owner"')) {
        captured.push({ sql: text, params: [...params] });
      }
    };
    try {
      await fn();
    } finally {
      db.$client.options.debug = previousDebug;
    }
    return captured;
  }

  async function genericPlanText(statement: Captured) {
    const result = await db.$client.unsafe(`EXPLAIN (GENERIC_PLAN) ${statement.sql}`, statement.params as never[]);
    const rows = Array.isArray(result) ? result : [result];
    return rows.map((row: Record<string, unknown>) => String(row["QUERY PLAN"] ?? "")).join("\n");
  }

  it("matches base-A candidate rows, pages discovery, and drives it from chat_actions_wake_notice_created_idx", async () => {
    const { companyId } = await seed();
    const notices = createInboundWakeNotices(db, {
      authorizeInboundWakeup: (async () => {
        throw new Error("unused");
      }) as never,
      enqueueFailedChatRetryPublications: async () => 0,
      authorizeRetainedChatSourcePublication: async () => false,
      isExternalActionAuthorizationChange: () => false,
      isShuttingDown: () => true,
    });

    // (a) Candidate rows equal base A's statement on the seeded mix.
    const candidateSelects = await captureChatActionSelects(async () => {
      // These notices are built as stopping, so the pass ends at its first candidate: this test reads the statement only.
      await expect(notices.reconcileInboundWakeNotices({ scope: { companyId }, limit: 200 }))
        .rejects.toThrow("Inbound wake notice reconciliation stopped");
    });
    const candidate = candidateSelects.find(
      (statement) => statement.sql.includes("notice_issue_id") && /order by/i.test(statement.sql),
    );
    expect(candidate).toBeDefined();
    const actualRows = await db.$client.unsafe(candidate!.sql, candidate!.params as never[]) as unknown as Array<{
      id: string; company_id: string; notice_issue_id: string | null;
    }>;
    const normalize = (rows: Array<{ id: string; companyId: string; issueId: string | null }>) =>
      rows
        .map((row) => ({ id: row.id, companyId: row.companyId, issueId: row.issueId }))
        .sort((a, b) => a.id.localeCompare(b.id));
    const actual = normalize(actualRows.map((row) => ({
      id: row.id, companyId: row.company_id, issueId: row.notice_issue_id,
    })));
    const legacy = normalize((await legacyCandidateRows(db, companyId)).map((row) => ({
      id: row.action.id, companyId: row.action.companyId, issueId: row.issueId,
    })));
    expect(actual).toEqual(legacy);
    expect(actual.length).toBeGreaterThan(0);
    expect(legacy.every((row) => row.issueId !== null)).toBe(true);

    // (b) The discovery is a bounded keyset page with a retained cursor.
    const worker = chatInboundWakeNoticeWork(notices);
    const discoverySelects = await captureChatActionSelects(async () => {
      const firstRaw = await worker.load({ companyId });
      const first = firstRaw as unknown as TestEntry[] | { rows: TestEntry[]; complete: boolean };
      expect.soft(Array.isArray(first)).toBe(false);
      if (!Array.isArray(first)) {
        expect.soft(first.complete).toBe(false);
        expect.soft(first.rows.length).toBeGreaterThan(0);
        expect.soft(first.rows.length).toBeLessThanOrEqual(200);
      }
      const seen = new Set<string>();
      let current: TestEntry[] | { rows: TestEntry[]; complete: boolean } = first;
      let pages = 0;
      while (pages < 10) {
        pages += 1;
        const rows = Array.isArray(current) ? current : current.rows;
        for (const row of rows) seen.add(row.id);
        if (Array.isArray(current) || current.complete) break;
        current = (await worker.load({ companyId })) as unknown as TestEntry[] | { rows: TestEntry[]; complete: boolean };
      }
      const allLegacy = await legacyCandidateRows(db, companyId, 1000);
      const expectedScopes = new Set(allLegacy.map((row) => `${row.action.companyId}:${row.issueId}`));
      expect.soft(seen.size).toBe(expectedScopes.size);
      expect.soft(pages).toBeGreaterThan(1);
    });
    const discovery = discoverySelects.find(
      (statement) => statement.sql.includes("inbound_notice_page") || /^\s*select distinct/i.test(statement.sql),
    );
    expect(discovery).toBeDefined();

    // (c) EXPLAIN (GENERIC_PLAN): chat_actions_wake_notice_created_idx drives the
    // discovery scan, with no per-conversation BitmapAnd on chat_actions_provider_action_uq.
    const plan = await genericPlanText(discovery!);
    const scanLines = plan.split("\n").filter((line) =>
      /\b(?:Index Only Scan|Index Scan|Bitmap Heap Scan|Bitmap Index Scan|Seq Scan)\b.*\bon chat_actions\b/.test(line));
    expect.soft(scanLines[0], plan).toContain("chat_actions_wake_notice_created_idx");
    expect.soft(plan, plan).not.toContain("chat_actions_provider_action_uq");
  }, 120_000);
});

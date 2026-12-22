import { randomUUID } from "node:crypto";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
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
  chatIdentityLinks,
  chatMessageLinks,
  chatPublications,
  companies,
  companyMemberships,
  createDb,
  issueComments,
  issues,
  toolApplications,
  toolConnections,
  type Db,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { credentialFingerprint } from "../services/chat-channels/credential-fingerprint.js";
import { chatChannelService } from "../services/chat-channels.js";
import { notifyChatInboundWakeNotices } from "../services/chat-inbound-wake-notice-notifications.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { heartbeatService } from "../services/heartbeat.js";
import { chatInboundWakeNoticeWork } from "../services/chat-inbound-wake-notice-work.js";
import { inboundWakePublicationKey } from "../services/chat-inbound-wakeup-publications.js";
import { createDurableChatWakeupRequest, SILENT_CHAT_WAKE_SETTLEMENT_KEY } from "../services/durable-chat-wakeup.js";

// Fork: the discovery sweep is driven by chat_actions_wake_notice_created_idx and
// bounded by a keyset page. This suite seeds endpoints with many tasks,
// conversations and endpoint actions, runs the real channel service's sweep to the
// end, checks the published notices page by page and against the base-A statement's
// candidate rows, and asserts the generic plan for the discovery statement. It also
// bounds what a person's send reads, and checks that one sweep gives a task once.

const support = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = support.supported ? describe : describe.skip;

type Captured = { sql: string; params: unknown[] };
type TestEntry = { id: string; companyId: string; issueId: string };

const GENERATED_TASKS = 400;
const ENDPOINT_ACTIONS = 20_000;
/** What a delivery must carry for the real authorization to accept it. */
const DELIVERED_EVENT = { runtimeContext: { generation: 0, credentialFingerprint: credentialFingerprint([]) } };

/** The saved wake receipt that admission writes for an inbound chat action. */
function wakeReceipt(action: { id: string; companyId: string; payload: Record<string, unknown> }, settled: Record<string, unknown> = {}) {
  const payload = action.payload as Record<"agentId" | "issueId" | "commentId" | "requestedByActorId", string>;
  const requestedByActorType = action.payload.requestedByActorType as "user";
  const identity = {
    id: action.id,
    companyId: action.companyId,
    agentId: payload.agentId,
    requestedByActorType,
    requestedByActorId: payload.requestedByActorId,
  };
  const { idempotencyKey } = createDurableChatWakeupRequest({
    ...identity,
    issueId: payload.issueId,
    commentId: payload.commentId,
    requestedAt: new Date(),
    authorize: async () => {},
  });
  return {
    ...identity,
    idempotencyKey,
    source: "on_demand",
    status: "deferred_issue_execution",
    payload: { issueId: payload.issueId, commentId: (action.payload as { commentId: string }).commentId, ...settled },
  };
}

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
  let service: ReturnType<typeof chatChannelService> | undefined;

  // A database per case: the sweep is instance-wide, so another case's history would move its pages.
  beforeEach(async () => {
    const tempDb = await startEmbeddedPostgresTestDatabase("paperclip-wake-notice-discovery-");
    db = createDb(tempDb.connectionString);
    cleanup = tempDb.cleanup;
  }, 60_000);

  afterEach(async () => {
    await service?.shutdown();
    service = undefined;
    await cleanup?.();
  });

  async function seedEndpoint() {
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
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: "user-1", status: "active", membershipRole: "member" });
    await db.insert(chatIdentityLinks).values({ companyId, endpointId, principalId, paperclipUserId: "user-1", status: "linked" });
    return { companyId, agentId, endpointId, principalId };
  }

  async function seed({ tasks, noise, afterSeconds = 0 }: { tasks: number; noise: number; afterSeconds?: number }) {
    const { companyId, agentId, endpointId, principalId } = await seedEndpoint();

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
        isDirectMessage: true,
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
        normalizedEvent: DELIVERED_EVENT,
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
      await db.insert(chatMessageLinks).values({
        companyId,
        endpointId,
        conversationId,
        deliveryId,
        commentId,
        providerMessageId: `in-${commentId}`,
        direction: "inbound",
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
      const [action] = await db.select().from(chatActions).where(eq(chatActions.id, actionId));
      await db.insert(agentWakeupRequests).values(
        wakeReceipt(action!, kind === "silent" ? { [SILENT_CHAT_WAKE_SETTLEMENT_KEY]: true } : {}),
      );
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
       from generate_series(1, ${tasks}) g`,
      [companyId, agentId],
    );
    await db.$client.unsafe(
      `insert into chat_conversations (id, company_id, endpoint_id, external_conversation_id, external_thread_id, external_label, issue_id, state, session_generation, is_direct_message)
       select gen_random_uuid(), $1::uuid, $2::uuid, 'C-' || i.id, 'thread-' || i.id, '#general', i.id, 'active', 1, true
       from issues i where i.company_id = $1::uuid and i.title like 'Batch %'`,
      [companyId, endpointId],
    );
    await db.$client.unsafe(
      `insert into chat_deliveries (id, company_id, endpoint_id, conversation_id, principal_id, provider_event_id, deduplication_key, event_kind, state, normalized_event)
       select gen_random_uuid(), $1::uuid, $2::uuid, c.id, $3::uuid, 'evt-' || c.id, 'dedup-' || c.id, 'message', 'processed', $4::text::jsonb
       from chat_conversations c join issues i on i.id = c.issue_id
       where c.company_id = $1::uuid and i.title like 'Batch %'`,
      [companyId, endpointId, principalId, JSON.stringify(DELIVERED_EVENT)],
    );
    await db.$client.unsafe(
      `insert into issue_comments (id, company_id, issue_id, author_type, author_user_id, body)
       select gen_random_uuid(), i.company_id, i.id, 'user', 'user-1', 'hello'
       from issues i where i.company_id = $1::uuid and i.title like 'Batch %'`,
      [companyId],
    );
    await db.$client.unsafe(
      `insert into chat_message_links (company_id, endpoint_id, conversation_id, delivery_id, comment_id, provider_message_id, direction)
       select c.company_id, c.endpoint_id, c.id, d.id, ic.id, 'in-' || ic.id, 'inbound'
       from chat_conversations c
       join issues i on i.id = c.issue_id and i.title like 'Batch %'
       join chat_deliveries d on d.conversation_id = c.id
       join issue_comments ic on ic.issue_id = i.id
       where c.company_id = $1::uuid`,
      [companyId],
    );
    await db.$client.unsafe(
      `insert into chat_actions (id, company_id, endpoint_id, delivery_id, conversation_id, principal_id, kind, provider_action_id, status, payload, created_at)
       select gen_random_uuid(), i.company_id, $2::uuid, d.id, c.id, $3::uuid, 'inbound_wakeup', 'iw-' || i.id, 'processed',
         jsonb_build_object('version',1,'issueId',i.id::text,'agentId',i.assignee_agent_id::text,'commentId',ic.id::text,'sessionGeneration',c.session_generation,'requestedByActorType','user','requestedByActorId','user-1'),
         now() + ((g + ${afterSeconds}) * interval '1 second')
       from (select i.*, row_number() over (order by i.id) g from issues i where i.company_id = $1::uuid and i.title like 'Batch %') i
       join chat_conversations c on c.company_id = i.company_id and c.issue_id = i.id
       join chat_deliveries d on d.company_id = c.company_id and d.conversation_id = c.id
       join issue_comments ic on ic.company_id = i.company_id and ic.issue_id = i.id
       where i.company_id = $1::uuid`,
      [companyId, endpointId, principalId],
    );
    const mixed = new Set(mix.map((row) => row.actionId));
    const batch = await db.select().from(chatActions)
      .where(and(eq(chatActions.companyId, companyId), eq(chatActions.kind, "inbound_wakeup")));
    await db.insert(agentWakeupRequests).values(batch.filter((row) => !mixed.has(row.id)).map((row) => wakeReceipt(row)));
    await db.$client.unsafe(
      `insert into chat_actions (company_id, endpoint_id, kind, provider_action_id, status, payload, result)
       select $1::uuid, $2::uuid,
         case when g % 3 = 0 then 'github_response_comment' when g % 3 = 1 then 'slack_board_message' else 'github_review_check' end,
         'endpoint-noise-' || g, 'processed',
         jsonb_build_object('issueId', gen_random_uuid()::text, 'body', repeat('x', 200)),
         jsonb_build_object('final', true)
       from generate_series(1, ${noise}) g`,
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

  type Endpoint = Awaited<ReturnType<typeof seedEndpoint>>;

  function startService() {
    return service = chatChannelService(db, { heartbeat: heartbeatService(db), publicBaseUrl: "https://paperclip.example" });
  }

  async function addTask({ companyId, agentId, endpointId }: Endpoint) {
    const issueId = randomUUID();
    const conversationId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Chat task", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(chatConversations).values({
      id: conversationId,
      companyId,
      endpointId,
      externalConversationId: `C-${conversationId}`,
      externalThreadId: `thread-${conversationId}`,
      externalLabel: "#general",
      issueId,
      state: "active",
      sessionGeneration: 1,
      isDirectMessage: true,
    });
    return { issueId, conversationId };
  }

  const at = (second: number) => new Date(Date.UTC(2026, 0, 1) + second * 1000);

  /** Accepted messages still waiting for the agent. Without its inbound message link a message stays
   * a candidate for the sweep, and authorization refuses it on every check. */
  async function addMessages(
    { companyId, agentId, endpointId, principalId }: Endpoint,
    { issueId, conversationId }: Awaited<ReturnType<typeof addTask>>,
    seconds: number[],
    { refused }: { refused: boolean },
  ) {
    const rows = seconds.map((second) => ({ second, deliveryId: randomUUID(), commentId: randomUUID(), id: randomUUID() }));
    await db.insert(chatDeliveries).values(rows.map((row) => ({
      id: row.deliveryId, companyId, endpointId, conversationId, principalId,
      providerEventId: `evt-${row.deliveryId}`, deduplicationKey: `dedup-${row.deliveryId}`,
      eventKind: "message" as const, state: "processed" as const, normalizedEvent: DELIVERED_EVENT,
    })));
    await db.insert(issueComments).values(rows.map((row) => ({
      id: row.commentId, companyId, issueId, authorType: "user" as const, authorUserId: "user-1", body: "hello",
    })));
    if (!refused) await db.insert(chatMessageLinks).values(rows.map((row) => ({
      companyId, endpointId, conversationId, deliveryId: row.deliveryId, commentId: row.commentId,
      providerMessageId: `in-${row.commentId}`, direction: "inbound" as const,
    })));
    const actions = await db.insert(chatActions).values(rows.map((row) => ({
      id: row.id, companyId, endpointId, deliveryId: row.deliveryId, conversationId, principalId,
      kind: "inbound_wakeup" as const, providerActionId: `inbound_wakeup:${row.deliveryId}`,
      status: "processed" as const, createdAt: at(row.second),
      payload: {
        version: 1, issueId, agentId, commentId: row.commentId, sessionGeneration: 1,
        requestedByActorType: "user", requestedByActorId: "user-1",
      },
    }))).returning();
    await db.insert(agentWakeupRequests).values(actions.map((action) => wakeReceipt(action)));
    return actions.map((action) => ({ id: action.id, commentId: String(action.payload.commentId) }));
  }

  /** Settled inbound rows with no wake receipt: they take places in a discovery page and give no task. */
  async function addHistory({ companyId, endpointId }: Endpoint, seconds: number[]) {
    await db.insert(chatActions).values(seconds.map((second) => ({
      companyId, endpointId, kind: "inbound_wakeup" as const, providerActionId: `history-${randomUUID()}`,
      status: "processed" as const, payload: {}, createdAt: at(second),
    })));
  }

  const range = (from: number, count: number) => Array.from({ length: count }, (_, index) => from + index);

  /** chat_actions rows the statement reads, as a prepared statement under a forced generic plan. */
  async function chatActionRowsRead(statement: Captured) {
    const literal = (value: unknown) => typeof value === "number" ? String(value)
      : value === null || value === undefined ? "NULL"
        : `'${(value instanceof Date ? value.toISOString() : String(value)).replace(/'/g, "''")}'`;
    const name = `wake_notice_${randomUUID().replace(/-/g, "_")}`;
    const args = statement.params.length ? `(${statement.params.map(literal).join(", ")})` : "";
    const [row] = await db.$client.begin(async (tx) => {
      await tx.unsafe("SET LOCAL plan_cache_mode = force_generic_plan");
      await tx.unsafe(`PREPARE ${name} AS ${statement.sql}`);
      const plan = await tx.unsafe(`EXPLAIN (ANALYZE, FORMAT JSON) EXECUTE ${name}${args}`);
      await tx.unsafe(`DEALLOCATE ${name}`);
      return plan;
    });
    let rows = 0;
    const walk = (node: Record<string, unknown>) => {
      if (node["Relation Name"] === "chat_actions") {
        rows += (Number(node["Actual Rows"] ?? 0) + Number(node["Rows Removed by Filter"] ?? 0)) * Number(node["Actual Loops"] ?? 1);
      }
      for (const child of (node.Plans as Record<string, unknown>[] | undefined) ?? []) walk(child);
    };
    walk((row!["QUERY PLAN"] as Array<{ Plan: Record<string, unknown> }>)[0]!.Plan);
    return rows;
  }

  /** Queued notices as stored, the seeded already-published one included. */
  async function queuedNotices() {
    const rows = await db
      .select({
        companyId: chatPublications.companyId,
        issueId: chatPublications.issueId,
        conversationId: chatPublications.conversationId,
        idempotencyKey: chatPublications.idempotencyKey,
      })
      .from(chatPublications)
      .where(sql`${chatPublications.idempotencyKey} like 'wake:%:queued:%'`);
    return rows.map((row) => ({ ...row, wakeId: row.idempotencyKey.split(":")[1]! }));
  }

  /** Base A's candidate rows. Read them before a sweep: a published notice ends candidacy. */
  async function expectedRows(companyIds: string[]) {
    const rows = [];
    for (const companyId of companyIds) rows.push(...await legacyCandidateRows(db, companyId, 1000));
    return rows.map((row) => ({ wakeId: row.action.id, companyId: row.action.companyId, issueId: row.issueId! }));
  }

  const scopeKey = (row: { companyId: string; issueId: string | null }) => `${row.companyId}:${row.issueId}`;

  /** Every conversation has at most one queued notice, and the sweep added exactly base A's rows. */
  async function expectExactlyTheCandidateNotices(
    before: Awaited<ReturnType<typeof queuedNotices>>,
    expected: Awaited<ReturnType<typeof expectedRows>>,
  ) {
    const after = await queuedNotices();
    expect(new Set(after.map((row) => row.conversationId)).size).toBe(after.length);
    const old = new Set(before.map((row) => row.idempotencyKey));
    const byWake = <Row extends { wakeId: string }>(rows: Row[]) => rows.sort((a, b) => a.wakeId.localeCompare(b.wakeId));
    expect(byWake(after.filter((row) => !old.has(row.idempotencyKey))
      .map((row) => ({ wakeId: row.wakeId, companyId: row.companyId, issueId: row.issueId }))))
      .toEqual(byWake([...expected]));
  }

  it("publishes one queued notice per conversation on every bounded page, matching base-A rows, and drives discovery from chat_actions_wake_notice_created_idx", async () => {
    const first = await seed({ tasks: GENERATED_TASKS, noise: ENDPOINT_ACTIONS });
    // A second company whose batch sorts after the first one's, so only a later page reaches it.
    const second = await seed({ tasks: 10, noise: 0, afterSeconds: 3_600 });
    const service = startService();
    const worker = chatInboundWakeNoticeWork(service);
    type Loaded = TestEntry[] | { rows: TestEntry[]; complete: boolean };
    type Entry = Parameters<typeof worker.check>[0];

    // The unscoped sweep, as the scheduler runs it: load a page, check each entry, load the next.
    async function sweep() {
      const pages: TestEntry[][] = [];
      for (;;) {
        expect(pages.length).toBeLessThan(10);
        const loaded = (await worker.load()) as unknown as Loaded;
        const rows = Array.isArray(loaded) ? loaded : loaded.rows;
        const before = await queuedNotices();
        const noticed = new Set(before.map(scopeKey));
        for (const entry of rows) expect(await worker.check(entry as unknown as Entry)).toBeNull();
        const after = await queuedNotices();
        for (const entry of rows) expect(after.filter((row) => scopeKey(row) === scopeKey(entry))).toHaveLength(1);
        expect(after.length - before.length).toBe(rows.filter((entry) => !noticed.has(scopeKey(entry))).length);
        pages.push(rows);
        if (Array.isArray(loaded) || loaded.complete) return pages;
      }
    }

    // (a) Publications equal base A's candidate rows: none missing, none extra, none twice.
    const expected = await expectedRows([first.companyId, second.companyId]);
    expect(expected).toHaveLength(GENERATED_TASKS + 10 + 2);
    const seeded = await queuedNotices();
    let pages: TestEntry[][] = [];
    const discoverySelects = await captureChatActionSelects(async () => {
      pages = await sweep();
    });
    await expectExactlyTheCandidateNotices(seeded, expected);

    // (b) The discovery is a bounded keyset page with a retained cursor, across both companies.
    expect.soft(pages.length).toBeGreaterThan(1);
    for (const rows of pages) expect.soft(rows.length).toBeLessThanOrEqual(200);
    expect.soft(pages.at(-1)!.some((row) => row.companyId === second.companyId)).toBe(true);
    expect(pages.flat().map(scopeKey).sort()).toEqual(expected.map(scopeKey).sort());

    // A second full sweep finds nothing left and adds no notice.
    const settled = await queuedNotices();
    expect((await sweep()).flat()).toEqual([]);
    expect(await queuedNotices()).toHaveLength(settled.length);

    // The company-wide reconcile pages its own candidate read; it publishes the same rows.
    const third = await seed({ tasks: 250, noise: 0 });
    const thirdExpected = await expectedRows([third.companyId]);
    const thirdSeeded = await queuedNotices();
    let cursor: Awaited<ReturnType<typeof service.reconcileInboundWakeNotices>>["nextCursor"] = null;
    let passes = 0;
    do {
      const result = await service.reconcileInboundWakeNotices({ scope: { companyId: third.companyId }, limit: 200, cursor });
      expect(result.contended).toBe(false);
      expect(result.inserted).toBeLessThanOrEqual(200);
      cursor = result.nextCursor;
      passes += 1;
    } while (cursor && passes < 10);
    expect(passes).toBe(2);
    await expectExactlyTheCandidateNotices(thirdSeeded, thirdExpected);

    // (c) EXPLAIN (GENERIC_PLAN): chat_actions_wake_notice_created_idx drives the
    // discovery scan, with no per-conversation BitmapAnd on chat_actions_provider_action_uq.
    const discovery = discoverySelects.find(
      (statement) => statement.sql.includes("inbound_notice_page") || /^\s*select distinct/i.test(statement.sql),
    );
    expect(discovery).toBeDefined();
    const plan = await genericPlanText(discovery!);
    const scanLines = plan.split("\n").filter((line) =>
      /\b(?:Index Only Scan|Index Scan|Bitmap Heap Scan|Bitmap Index Scan|Seq Scan)\b.*\bon chat_actions\b/.test(line));
    expect.soft(scanLines[0], plan).toContain("chat_actions_wake_notice_created_idx");
    expect.soft(plan, plan).not.toContain("chat_actions_provider_action_uq");
  }, 180_000);

  it("reads one page per send, and still reaches a waiting message behind a page of settled ones", async () => {
    const endpoint = await seedEndpoint();
    const task = await addTask(endpoint);
    // Two send pages of rows that don't qualify lie ahead of the waiting message.
    await addHistory(endpoint, range(0, 120));
    const [waiting] = await addMessages(endpoint, task, [120], { refused: false });
    for (let from = 121; from < 1_121; from += 500) await addMessages(endpoint, task, range(from, 500), { refused: true });
    // Most chat actions are other kinds, as in a real history.
    await db.$client.unsafe(
      `insert into chat_actions (company_id, endpoint_id, kind, provider_action_id, status, payload)
       select $1::uuid, $2::uuid, 'slack_board_message', 'noise-' || g, 'processed', jsonb_build_object('body', repeat('x', 200))
       from generate_series(1, 5000) g`,
      [endpoint.companyId, endpoint.endpointId],
    );
    await db.$client.unsafe("analyze");
    const service = startService();

    const sends: Captured[][] = [];
    for (let send = 1; send <= 3; send++) {
      const reply = randomUUID();
      await db.insert(issueComments).values({ id: reply, companyId: endpoint.companyId, issueId: task.issueId, authorType: "user", authorUserId: "user-1", body: "a reply" });
      sends.push(await captureChatActionSelects(() => service.publishComment(endpoint.endpointId, task.conversationId, reply)));
    }

    expect((await queuedNotices()).map((row) => row.wakeId)).toEqual([waiting!.id]);
    // One candidate read inside each send, of one page of 50 and the row that says whether more follow.
    expect(sends.map((selects) => selects.length)).toEqual([1, 1, 1]);
    const read: number[] = [];
    for (const [statement] of sends) read.push(await chatActionRowsRead(statement!));
    expect(Math.max(...read), `chat_actions rows read by each send: ${read.join(", ")}`).toBeLessThanOrEqual(51);
  }, 180_000);

  it("keeps a task's walk when a later discovery page names the same task", async () => {
    const endpoint = await seedEndpoint();
    const task = await addTask(endpoint);
    const refused = await addMessages(endpoint, task, range(0, 100), { refused: true });
    await addHistory(endpoint, range(100, 100));
    const [accepted] = await addMessages(endpoint, task, [200], { refused: false });
    await db.$client.unsafe("analyze");
    const service = startService();

    // The committed notice is the event: no polling.
    await db.$client.unsafe(`
      create function tell_queued_notice() returns trigger language plpgsql as
        $$ begin perform pg_notify('queued_notice', new.comment_id::text); return new; end $$;
      create trigger tell_queued_notice after insert on chat_publications for each row execute function tell_queued_notice();`);
    let published!: () => void;
    const notice = new Promise<void>((resolve) => { published = resolve; });
    await db.$client.listen("queued_notice", (commentId) => { if (commentId === accepted!.commentId) published(); });

    const checks = new Map(refused.map((message) => [message.id, 0]));
    const previousDebug = db.$client.options.debug;
    db.$client.options.debug = (_connection: number, text: string, params: unknown[]) => {
      const id = String(params[0]);
      if (/^select .* from "agent_wakeup_requests" where "agent_wakeup_requests"\."id" = \$1$/.test(text) && checks.has(id)) {
        checks.set(id, checks.get(id)! + 1);
      }
    };
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: (error) => errors.push(error) });
    try {
      // The wiring app.ts uses.
      chatInboundWakeNoticeWork(service).register(coordinator, () => true);
      await notice;
    } finally {
      await coordinator.stop();
      db.$client.options.debug = previousDebug;
    }
    expect(errors).toEqual([]);
    // Each refused candidate was checked once on the way to the accepted one behind them.
    expect([...new Set(checks.values())]).toEqual([1]);
  }, 180_000);

  it("starts a changed task again once, and the running sweep leaves that walk alone", async () => {
    const endpoint = await seedEndpoint();
    const task = await addTask(endpoint);
    // 260 refused messages take three batches of the task's walk. The first 200 fill page one, and the
    // last 60 lie on page four, so the sweep meets the task again while the restarted walk is open.
    const firstBatch = (await addMessages(endpoint, task, range(0, 200), { refused: true })).slice(0, 100);
    await addHistory(endpoint, range(200, 400));
    await addMessages(endpoint, task, range(600, 60), { refused: true });
    await db.$client.unsafe("analyze");
    const service = startService();

    await db.$client.unsafe(`
      create function tell_queued_notice() returns trigger language plpgsql as
        $$ begin perform pg_notify('queued_notice', new.comment_id::text); return new; end $$;
      create trigger tell_queued_notice after insert on chat_publications for each row execute function tell_queued_notice();`);
    const order: string[] = [];
    let waitingFor: string | undefined;
    let published!: () => void;
    const notice = new Promise<void>((resolve) => { published = resolve; });
    await db.$client.listen("queued_notice", (commentId) => {
      if (commentId !== waitingFor) return;
      order.push("notice published");
      published();
    });

    // The worker's own admission gate, which app.ts closes for a standby or a drain.
    let admitted = true;
    let held!: () => void;
    const firstWalk = new Promise<void>((resolve) => { held = resolve; });
    const checks = new Map(firstBatch.map((message) => [message.id, 0]));
    let walked = 0;
    let pages = 0;
    const previousDebug = db.$client.options.debug;
    db.$client.options.debug = (_connection: number, text: string, params: unknown[]) => {
      if (text.includes('"inbound_notice_page"') && ++pages === 4) order.push("page four read");
      const id = String(params[0]);
      if (!/^select .* from "agent_wakeup_requests" where "agent_wakeup_requests"\."id" = \$1$/.test(text) || !checks.has(id)) return;
      checks.set(id, checks.get(id)! + 1);
      if (++walked === firstBatch.length) {
        // The first batch of page one's walk: hold the worker before it can read page two.
        admitted = false;
        held();
      } else if (walked === 2 * firstBatch.length) order.push("restarted batch checked");
    };
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: (error) => errors.push(error) });
    try {
      const work = chatInboundWakeNoticeWork(service).register(coordinator, () => admitted);
      await firstWalk;
      // A new message arrives, told the way the product tells it, before the sweep reaches the task's next page.
      const [message] = await addMessages(endpoint, task, [700], { refused: false });
      await db.transaction((tx) => notifyChatInboundWakeNotices(tx, { companyId: endpoint.companyId, issueId: task.issueId }));
      expect(pages).toBe(1);
      for (const id of checks.keys()) checks.set(id, 0);
      waitingFor = message!.commentId;
      admitted = true;
      work.wake();
      await notice;
    } finally {
      await coordinator.stop();
      db.$client.options.debug = previousDebug;
    }
    expect(errors).toEqual([]);
    // The restarted walk was still open when the sweep read the task's next page.
    expect(order).toEqual(["restarted batch checked", "page four read", "notice published"]);
    // After the change the walk ran from the start once, and no later page restarted it.
    expect([...new Set(checks.values())]).toEqual([1]);
  }, 180_000);

  it("gives a task once per sweep, again after each change to it, and again in the next sweep", async () => {
    const endpoint = await seedEndpoint();
    const unchanged = await addTask(endpoint);
    const changed = await addTask(endpoint);
    await addMessages(endpoint, unchanged, [0], { refused: true });
    await addMessages(endpoint, changed, [1], { refused: true });
    await addHistory(endpoint, range(2, 198));
    await addMessages(endpoint, unchanged, [200], { refused: true });
    await addMessages(endpoint, changed, [201], { refused: true });
    await db.$client.unsafe("analyze");
    const worker = chatInboundWakeNoticeWork(startService());
    type Entry = Parameters<typeof worker.check>[0];
    const load = async (scope?: { companyId: string; issueId?: string }) => {
      const loaded = (await worker.load(scope)) as unknown as Entry[] | { rows: Entry[]; complete: boolean };
      return Array.isArray(loaded) ? { rows: loaded, complete: true } : loaded;
    };
    const tasks = (rows: Entry[]) => rows.map((row) => row.issueId).sort();
    const both = [unchanged.issueId, changed.issueId].sort();

    const first = await load();
    expect({ tasks: tasks(first.rows), complete: first.complete }).toEqual({ tasks: both, complete: false });
    for (const entry of first.rows) expect(await worker.check(entry)).toBeNull();

    // A new message arrives for one task before the second page is read.
    const [message] = await addMessages(endpoint, changed, [202], { refused: false });
    const change = await load({ companyId: endpoint.companyId, issueId: changed.issueId });
    expect(tasks(change.rows)).toEqual([changed.issueId]);
    expect(await worker.check(change.rows[0]!)).toBeNull();
    expect((await queuedNotices()).map((row) => row.wakeId)).toEqual([message!.id]);
    // A second change to it starts it again.
    expect(tasks((await load({ companyId: endpoint.companyId, issueId: changed.issueId })).rows)).toEqual([changed.issueId]);

    const second = await load();
    expect({ tasks: tasks(second.rows), complete: second.complete }).toEqual({ tasks: [], complete: true });

    // The sweep ended, so the next one gives both again.
    expect(tasks((await load()).rows)).toEqual(both);
  }, 180_000);
});

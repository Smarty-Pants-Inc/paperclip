import type { DbOrTransaction } from "../runtime-types.js";
import { notifyChatPublicationWork } from "../../chat-work-notifications.js";
import { and, asc, eq, inArray, isNull, or, sql, type SQL } from "drizzle-orm";
import { alias } from "drizzle-orm/pg-core";
import type { Db } from "@paperclipai/db";
import { agentWakeupRequests, chatActions, chatConversations, chatDeliveries, chatEndpoints, chatMessageLinks, chatPublications, issueComments, issues } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { NativeChatReviewPresentationContentionError } from "../../native-runtime/native-chat-review-presentation.js";
import { isExternalChatWaitAuthorizationContention } from "../../native-runtime/chat-attachment-reuse.js";
import { projectSafeChatPublication } from "../../chat-publication-projection.js";
import { inboundWakePublicationKey, inboundWakePublicationText, parseInboundWakePublicationKey, resolveInboundWakeReceipt } from "../../chat-inbound-wakeup-publications.js";
import { inboundWakeScope, type createInboundWakeAuthority } from "./wakeup-authorization.js";
import { SILENT_CHAT_WAKE_SETTLEMENT_KEY } from "../../durable-chat-wakeup.js";
import type { createChatFailedRunRetry } from "../failed-run-retry.js";
type NoticeOptions = {
  authorizeInboundWakeup: ReturnType<typeof createInboundWakeAuthority>["authorizeInboundWakeup"];
  enqueueFailedChatRetryPublications: ReturnType<typeof createChatFailedRunRetry>["enqueueFailedChatRetryPublications"];
  authorizeRetainedChatSourcePublication: (tx: DbOrTransaction, publication: typeof chatPublications.$inferSelect) => Promise<boolean>;
  isExternalActionAuthorizationChange: (error: unknown) => boolean;
  isShuttingDown: () => boolean;
};
export type InboundWakeNoticeScope = { companyId: string; issueId?: string };
export type InboundWakeNoticeCursor = { createdAt: string; id: string };
export type InboundWakeNoticeScopeRow = { companyId: string; issueId: string };
export type InboundWakeNoticeScopePage = { rows: InboundWakeNoticeScopeRow[]; complete: boolean; nextCursor: InboundWakeNoticeCursor | null };
type NoticeCandidate = { action: typeof chatActions.$inferSelect; cursorCreatedAt: string };

export function createInboundWakeNotices(db: Db, options: NoticeOptions) {
  const { authorizeInboundWakeup, enqueueFailedChatRetryPublications, authorizeRetainedChatSourcePublication, isExternalActionAuthorizationChange } = options;
  let inboundWakeNoticeCursor: InboundWakeNoticeCursor | null = null;
  async function currentInboundWakeNotice(
    tx: DbOrTransaction,
    action: typeof chatActions.$inferSelect,
    terminal: boolean,
  ) {
    const identityLock = await tx.execute(
      sql`select pg_try_advisory_xact_lock(hashtextextended(${`chat-identity:${action.companyId}:${action.principalId}`}, 0)) as locked`,
    );
    if (!identityLock[0]?.locked)
      throw new NativeChatReviewPresentationContentionError();
    const authorized = await authorizeInboundWakeup(tx, action, {
      nonblocking: true,
      terminal,
    });
    // The policy locks above serialize destination/identity changes. Re-read
    // both receipts under NOWAIT locks: cancellation can update them without
    // taking the policy locks, and must win if it committed first.
    const [delivery] = await tx
      .select()
      .from(chatDeliveries)
      .where(eq(chatDeliveries.id, action.deliveryId!))
      .for("update", { noWait: true });
    const [currentAction] = await tx
      .select()
      .from(chatActions)
      .where(eq(chatActions.id, action.id))
      .for("update", { noWait: true });
    if (
      !currentAction ||
      inboundWakeScope(currentAction) !== inboundWakeScope(action) ||
      !["processed", "failed"].includes(currentAction.status) ||
      !delivery ||
      delivery.state !== "processed" ||
      delivery.companyId !== action.companyId ||
      delivery.endpointId !== action.endpointId ||
      delivery.conversationId !== action.conversationId ||
      delivery.principalId !== action.principalId
    )
      return null;
    const [comment] = await tx
      .select()
      .from(issueComments)
      .where(
        and(
          eq(issueComments.id, String(action.payload.commentId)),
          eq(issueComments.companyId, action.companyId),
          eq(issueComments.issueId, authorized.issue.id),
        ),
      )
      .for("share", { noWait: true });
    if (
      !comment ||
      (comment.deletedAt && !terminal) ||
      comment.authorUserId !==
      (action.payload.requestedByActorType === "user"
        ? action.payload.requestedByActorId
        : null)
    )
      return null;
    const [receipt] = await tx
      .select()
      .from(agentWakeupRequests)
      .where(eq(agentWakeupRequests.id, action.id))
      .for("update", { noWait: true });
    const ownerId =
      receipt?.payload?.coalescedIntoWakeupRequestId ?? receipt?.id;
    if (typeof ownerId !== "string" || !isUuidLike(ownerId)) return null;
    const owner =
      ownerId === receipt?.id
        ? receipt
        : await tx
          .select()
          .from(agentWakeupRequests)
          .where(eq(agentWakeupRequests.id, ownerId))
          .for("update", { noWait: true })
          .then((rows) => rows[0]);
    const resolved = resolveInboundWakeReceipt(
      currentAction,
      receipt ?? null,
      owner ?? null,
      terminal && comment.deletedAt !== null,
    );
    return resolved ? { ...resolved, ...authorized } : null;
  }

  async function inboundQueueNoticeStillVisible(
    tx: DbOrTransaction,
    publication: typeof chatPublications.$inferSelect,
  ) {
    if (publication.state !== "published" || !publication.providerMessageId)
      return false;
    const [link] = await tx
      .select({ id: chatMessageLinks.id })
      .from(chatMessageLinks)
      .where(
        and(
          eq(chatMessageLinks.companyId, publication.companyId),
          eq(chatMessageLinks.endpointId, publication.endpointId),
          eq(chatMessageLinks.conversationId, publication.conversationId),
          eq(chatMessageLinks.publicationId, publication.id),
          eq(chatMessageLinks.providerMessageId, publication.providerMessageId),
          eq(chatMessageLinks.direction, "outbound"),
          isNull(chatMessageLinks.commentId),
        ),
      )
      .for("update", { noWait: true });
    return Boolean(link);
  }

  // Keep UUID columns indexable. Match only canonical lowercase UUID text,
  // preserving the old comparison while malformed payloads match nothing.
  const payloadUuid = (value: SQL) =>
    sql<string>`(case when ${value} ~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$' then (${value})::uuid end)`;
  const payloadIssueId = payloadUuid(sql`${chatActions.payload}->>'issueId'`);
  const payloadAgentId = payloadUuid(sql`${chatActions.payload}->>'agentId'`);
  const payloadCommentId = payloadUuid(sql`${chatActions.payload}->>'commentId'`);
  const coalescedOwnerId = sql`${agentWakeupRequests.payload}->>'coalescedIntoWakeupRequestId'`;

  // Fork: every candidate query starts from chat_actions' own partial index.
  // The materialized CTE fixes the candidate set and its (created_at, id) order
  // before the planner sees the joins, so it cannot drive the join from
  // chat_endpoints/chat_conversations and rebuild chat_actions_provider_action_uq
  // per conversation. The literal predicates let a generic plan prove
  // chat_actions_wake_notice_created_idx.
  function noticeCandidateSource(cursor: InboundWakeNoticeCursor | null, scope?: InboundWakeNoticeScope) {
    // Fork: a scope naming one task keeps the direct chat_actions read, which the
    // literal issue predicate drives through chat_actions_company_issue_kind_idx;
    // materializing every company candidate first would only add work there.
    if (scope?.issueId) return chatActions;
    const companyFilter = scope ? sql`and ${chatActions.companyId} = ${scope.companyId}` : sql``;
    const cursorFilter = cursor
      ? sql`and (${chatActions.createdAt}, ${chatActions.id}) > (${cursor.createdAt}::timestamptz, ${cursor.id}::uuid)`
      : sql``;
    return sql`(
      with "chat_action_candidates" as materialized (
        select * from ${chatActions}
        where ${chatActions.kind} = 'inbound_wakeup'
          and ${chatActions.status} in ('processed', 'failed')
          and "payload"->>'version' = '1'
          and "principal_id" is not null
          and (case when "payload"->>'issueId' ~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$' then ("payload"->>'issueId')::uuid end) is not null
          and (case when "payload"->>'agentId' ~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$' then ("payload"->>'agentId')::uuid end) is not null
          ${companyFilter}
          ${cursorFilter}
        order by ${chatActions.createdAt} asc, ${chatActions.id} asc
      )
      select * from "chat_action_candidates"
    ) as "chat_actions"`;
  }

  function noticeCandidateQuery(
    cursor: InboundWakeNoticeCursor | null,
    scope?: InboundWakeNoticeScope,
    source: SQL | typeof chatActions = noticeCandidateSource(cursor, scope),
  ) {
    const owner = alias(agentWakeupRequests, "chat_notice_owner");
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
    // A bounded keyset sweep, not an in-memory work queue. Advancing even past
    // revoked candidates prevents an inaccessible old message starving others.
    return db
      .select({
        action: {
          id: sql<string>`${chatActions.id}`.as("id"),
          companyId: sql<string>`${chatActions.companyId}`.as("company_id"),
          endpointId: sql<string>`${chatActions.endpointId}`.as("endpoint_id"),
          deliveryId: sql<string | null>`${chatActions.deliveryId}`.as("delivery_id"),
          conversationId: sql<string | null>`${chatActions.conversationId}`.as("conversation_id"),
          principalId: sql<string | null>`${chatActions.principalId}`.as("principal_id"),
          kind: sql<string>`${chatActions.kind}`.as("kind"),
          providerActionId: sql<string>`${chatActions.providerActionId}`.as("provider_action_id"),
          payload: sql<Record<string, unknown>>`${chatActions.payload}`.as("payload"),
          status: sql<string>`${chatActions.status}`.as("status"),
          result: sql<Record<string, unknown> | null>`${chatActions.result}`.as("result"),
          createdAt: sql<Date>`${chatActions.createdAt}`.mapWith(chatActions.createdAt).as("created_at"),
          updatedAt: sql<Date>`${chatActions.updatedAt}`.mapWith(chatActions.updatedAt).as("updated_at"),
        },
        cursorCreatedAt: sql<string>`${chatActions.createdAt}::text`.as("cursor_created_at"),
        issueId: payloadIssueId.as("notice_issue_id"),
      })
      .from(source)
      .innerJoin(
        agentWakeupRequests,
        eq(agentWakeupRequests.id, chatActions.id),
      )
      .innerJoin(
        owner,
        sql`${owner.id} = case when ${coalescedOwnerId} is null then ${agentWakeupRequests.id} else ${payloadUuid(coalescedOwnerId)} end`,
      )
      .innerJoin(
        issues,
        and(
          eq(issues.companyId, chatActions.companyId),
          eq(issues.id, payloadIssueId),
        ),
      )
      .innerJoin(
        chatEndpoints,
        and(
          eq(chatEndpoints.companyId, chatActions.companyId),
          eq(chatEndpoints.id, chatActions.endpointId),
        ),
      )
      .innerJoin(
        chatConversations,
        and(
          eq(chatConversations.companyId, chatActions.companyId),
          eq(chatConversations.id, chatActions.conversationId),
        ),
      )
      .innerJoin(
        chatDeliveries,
        and(
          eq(chatDeliveries.companyId, chatActions.companyId),
          eq(chatDeliveries.id, chatActions.deliveryId),
        ),
      )
      .leftJoinLateral(removedCommentState, sql`true`)
      .leftJoinLateral(visibleQueueState, sql`true`)
      .where(
        and(
          // Literals, not parameters: a prepared statement's generic plan can then prove the partial indexes'
          // predicates (chat_actions_company_issue_kind_idx, chat_actions_wake_notice_created_idx).
          sql`${chatActions.kind} = 'inbound_wakeup'`,
          sql`${chatActions.payload}->>'version' = '1'`,
          sql`${chatActions.principalId} is not null`,
          sql`${payloadIssueId} is not null`,
          sql`${payloadAgentId} is not null`,
          scope ? eq(chatActions.companyId, scope.companyId) : undefined,
          scope?.issueId
            ? and(
                eq(payloadIssueId, scope.issueId),
                sql`${chatActions.payload}->>'issueId' = ${scope.issueId}`,
              )
            : undefined,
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
              inArray(owner.status, [
                "deferred_issue_execution",
                "cancelled",
                "failed",
                "skipped",
              ]),
            ),
            and(noticeSourceRemoved, noticeHasVisibleQueue),
          ),
          sql`(( ${owner.status} = 'deferred_issue_execution'
          and ${agentWakeupRequests.status} not in ('cancelled','failed','skipped') and not (${noticeSourceRemoved}))
          or ${noticeHasVisibleQueue})`,
          cursor
            ? sql`(${chatActions.createdAt}, ${chatActions.id}) > (${cursor.createdAt}::timestamptz, ${cursor.id}::uuid)`
            : undefined,
          sql`not exists (select 1 from chat_publications notice
          where notice.company_id = ${chatActions.companyId}
            and notice.idempotency_key = 'wake:' || ${owner.id}::text || ':' ||
              (case when ${noticeSourceRemoved} then 'removed' when ${owner.status} = 'deferred_issue_execution'
                and ${agentWakeupRequests.status} not in ('cancelled','failed','skipped')
                then 'queued' else 'not_started' end) || ':' ||
              ${chatActions.endpointId}::text || ':' || ${chatActions.conversationId}::text)`,
        ),
      );
  }

  async function noticeCandidates(limit: number, cursor: InboundWakeNoticeCursor | null, scope?: InboundWakeNoticeScope): Promise<NoticeCandidate[]> {
    return noticeCandidateQuery(cursor, scope)
      .orderBy(asc(chatActions.createdAt), asc(chatActions.id))
      .limit(Math.max(1, Math.min(limit, 200)));
  }

  function continuation(candidates: NoticeCandidate[], limit: number): InboundWakeNoticeCursor | null {
    const last = candidates.at(-1);
    return candidates.length === limit && last
      ? { createdAt: last.cursorCreatedAt, id: last.action.id }
      : null;
  }

  async function projectNotices(candidates: Pick<NoticeCandidate, "action">[], signal?: AbortSignal) {
    let inserted = 0;
    let contended = false;
    for (const { action } of candidates) {
      signal?.throwIfAborted();
      if (options.isShuttingDown()) throw new Error("Inbound wake notice reconciliation stopped");
      try {
        inserted += await db.transaction(async (tx) => {
          const [receipt] = await tx
            .select()
            .from(agentWakeupRequests)
            .where(eq(agentWakeupRequests.id, action.id));
          const ownerId =
            receipt?.payload?.coalescedIntoWakeupRequestId ?? receipt?.id;
          if (
            typeof ownerId !== "string" ||
            !isUuidLike(ownerId) ||
            !action.conversationId
          )
            return 0;
          const queuedKey = inboundWakePublicationKey(
            ownerId,
            "queued",
            action.endpointId,
            action.conversationId,
          );
          const [prior] = await tx
            .select()
            .from(chatPublications)
            .where(
              and(
                eq(chatPublications.companyId, action.companyId),
                eq(chatPublications.idempotencyKey, queuedKey),
              ),
            );
          // Only the exact original notice may be retired; never post a failure
          // notice for input which never received a provider queue acknowledgement.
          if (
            prior &&
            (prior.state !== "published" ||
              prior.commentId !== action.payload.commentId)
          )
            return 0;
          const context = await currentInboundWakeNotice(
            tx,
            action,
            Boolean(prior),
          );
          if (
            !context ||
            context.ownerId !== ownerId ||
            context.state === "promoted" ||
            (context.state !== "queued" && !prior) ||
            (context.state === "queued" && prior)
          )
            return 0;
          if (prior && !(await inboundQueueNoticeStillVisible(tx, prior)))
            return 0;
          await notifyChatPublicationWork(tx);
          const rows = await tx
            .insert(chatPublications)
            .values({
              companyId: action.companyId,
              endpointId: action.endpointId,
              conversationId: action.conversationId,
              issueId: context.issue.id,
              commentId: String(action.payload.commentId),
              idempotencyKey: inboundWakePublicationKey(
                ownerId,
                context.state,
                action.endpointId,
                action.conversationId,
              ),
              payload: projectSafeChatPublication({
                classification: "external",
                source: "safe_milestone",
                text: inboundWakePublicationText(context.state),
                progressState: context.state === "queued" ? "queued" : "failed",
              }),
            })
            .onConflictDoNothing()
            .returning({ id: chatPublications.id });
          return rows.length;
        });
      } catch (error) {
        if (isExternalChatWaitAuthorizationContention(error)
          || error instanceof NativeChatReviewPresentationContentionError) contended = true;
        else if (!isExternalActionAuthorizationChange(error)) throw error;
      }
    }
    return { inserted, contended };
  }

  /** The explicit/manual API keeps its bounded cursor and combined retry-notice
   * behavior. Background owners reconcile the two duties independently. A person's
   * send waits for this call, so it reads one page and qualifies only that page. */
  async function enqueueInboundWakeupPublications(limit = 50): Promise<number> {
    if (options.isShuttingDown()) return 0;
    const retryInserted = await enqueueFailedChatRetryPublications(limit);
    const pageSize = Math.max(1, Math.min(limit, 200));
    const page = await readNoticePage(undefined, inboundWakeNoticeCursor, pageSize);
    inboundWakeNoticeCursor = page.nextCursor;
    const ids = page.rows.filter((row) => row.qualifies).map((row) => row.id);
    const candidates = ids.length
      ? await db.select({ action: chatActions }).from(chatActions).where(inArray(chatActions.id, ids))
        .orderBy(asc(chatActions.createdAt), asc(chatActions.id))
      : [];
    return retryInserted + (await projectNotices(candidates)).inserted;
  }

  // Fork: one bounded keyset page of settled inbound actions, shared by paged
  // discovery and a person's send. The page is materialized from
  // chat_actions_wake_notice_created_idx with literal predicates, ordered by
  // (created_at, id) and limited inside; the remaining joins qualify only that
  // page. The next cursor is the last row read, qualified or not, so a page of
  // rows that don't qualify never holds the sweep.
  async function readNoticePage(
    scope: InboundWakeNoticeScope | undefined,
    cursor: InboundWakeNoticeCursor | null,
    limit: number,
  ) {
    const pageCursorFilter = cursor
      ? sql`and (${chatActions.createdAt}, ${chatActions.id}) > (${cursor.createdAt}::timestamptz, ${cursor.id}::uuid)`
      : sql``;
    const pageCompanyFilter = scope ? sql`and ${chatActions.companyId} = ${scope.companyId}` : sql``;
    const qualifying = noticeCandidateQuery(null, scope, sql`"inbound_notice_page" as "chat_actions"`);
    const rows = await db.execute(sql`
      with "inbound_notice_page" as materialized (
        select ${chatActions}.* from ${chatActions}
        where ${chatActions.kind} = 'inbound_wakeup'
          and ${chatActions.status} in ('processed', 'failed')
          ${pageCompanyFilter}
          ${pageCursorFilter}
        order by ${chatActions.createdAt} asc, ${chatActions.id} asc
        limit ${limit + 1}
      ),
      "qualifying" as materialized (
        ${qualifying}
      )
      select
        page."id"::text as "id",
        page."created_at"::text as "cursor_created_at",
        page."company_id"::text as "company_id",
        (case when page."payload"->>'issueId' ~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$' then (page."payload"->>'issueId')::uuid end)::text as "notice_issue_id",
        (qualifying."id" is not null) as "qualifies"
      from "inbound_notice_page" page
      left join "qualifying" on "qualifying"."id" = page."id"
      order by page."created_at" asc, page."id" asc
    `);
    const raw = rows as unknown as Array<{
      id: string;
      cursor_created_at: string;
      company_id: string;
      notice_issue_id: string | null;
      qualifies: boolean;
    }>;
    const pageRows = raw.slice(0, limit);
    const last = pageRows.at(-1);
    return {
      rows: pageRows,
      nextCursor: raw.length > limit && last ? { createdAt: last.cursor_created_at, id: last.id } : null,
    };
  }

  // Callers that need the page contract pass the page options; the two-argument
  // API keeps its array result.
  async function loadInboundWakeNoticeScopePage(
    scope: InboundWakeNoticeScope | undefined,
    page: { cursor?: InboundWakeNoticeCursor | null; limit?: number },
  ): Promise<InboundWakeNoticeScopePage> {
    const { rows, nextCursor } = await readNoticePage(scope, page.cursor ?? null, Math.max(1, Math.min(page.limit ?? 200, 200)));
    const scopes = new Map<string, InboundWakeNoticeScopeRow>();
    for (const row of rows) {
      if (!row.qualifies || !row.notice_issue_id) continue;
      scopes.set(`${row.company_id}:${row.notice_issue_id}`, {
        companyId: row.company_id,
        issueId: row.notice_issue_id,
      });
    }
    return { rows: [...scopes.values()], complete: nextCursor === null, nextCursor };
  }

  async function loadInboundWakeNoticeScopes(scope?: InboundWakeNoticeScope, signal?: AbortSignal): Promise<InboundWakeNoticeScopeRow[]>;
  async function loadInboundWakeNoticeScopes(
    scope: InboundWakeNoticeScope | undefined,
    signal: AbortSignal | undefined,
    page: { cursor?: InboundWakeNoticeCursor | null; limit?: number },
  ): Promise<InboundWakeNoticeScopePage>;
  async function loadInboundWakeNoticeScopes(
    scope?: InboundWakeNoticeScope,
    signal?: AbortSignal,
    page?: { cursor?: InboundWakeNoticeCursor | null; limit?: number },
  ): Promise<InboundWakeNoticeScopeRow[] | InboundWakeNoticeScopePage> {
    signal?.throwIfAborted();
    if (scope?.issueId) {
      const rows = [{ companyId: scope.companyId, issueId: scope.issueId }];
      return page ? { rows, complete: true, nextCursor: null } : rows;
    }
    if (page) return loadInboundWakeNoticeScopePage(scope, page);
    const candidates = noticeCandidateQuery(null, scope);
    return db.selectDistinct({
      companyId: sql<string>`"inbound_notice_candidates"."company_id"`,
      issueId: sql<string>`"inbound_notice_candidates"."notice_issue_id"`,
    }).from(sql`(${candidates}) as "inbound_notice_candidates"`);
  }

  async function reconcileInboundWakeNotices(input: {
    scope: InboundWakeNoticeScope; limit?: number; cursor?: InboundWakeNoticeCursor | null; signal?: AbortSignal;
  }) {
    // Bound authorization work, not successful publications: denied history is
    // still a candidate check. The worker retains this precise cursor between
    // passes and resets it when a committed change invalidates the scope.
    input.signal?.throwIfAborted();
    const limit = Math.max(1, Math.min(input.limit ?? 100, 200));
    const candidates = await noticeCandidates(limit, input.cursor ?? null, input.scope);
    const result = await projectNotices(candidates, input.signal);
    return { ...result, nextCursor: continuation(candidates, limit) };
  }

  async function authorizeInboundWakePublication(
    tx: DbOrTransaction,
    publication: typeof chatPublications.$inferSelect,
  ) {
    const key = parseInboundWakePublicationKey(publication.idempotencyKey);
    if (key) {
      const [retry] = await tx
        .select({ kind: chatActions.kind })
        .from(chatActions)
        .where(
          and(
            eq(chatActions.id, key.wakeId),
            eq(chatActions.companyId, publication.companyId),
          ),
        );
      if (retry?.kind === "failed_run_retry")
        return authorizeRetainedChatSourcePublication(tx, publication);
    }
    if (
      !key ||
      key.endpointId !== publication.endpointId ||
      key.conversationId !== publication.conversationId ||
      !publication.commentId
    )
      return false;
    const actions = await tx
      .select()
      .from(chatActions)
      .where(
        and(
          eq(chatActions.companyId, publication.companyId),
          eq(chatActions.endpointId, publication.endpointId),
          eq(chatActions.conversationId, publication.conversationId),
          // A literal, so a generic plan can use chat_actions_company_issue_kind_idx.
          sql`${chatActions.kind} = 'inbound_wakeup'`,
          sql`${chatActions.payload}->>'issueId' = ${publication.issueId}`,
          sql`${chatActions.payload}->>'commentId' = ${publication.commentId}`,
        ),
      )
      .limit(2);
    if (actions.length !== 1) return false;
    if (key.state !== "queued") {
      const [prior] = await tx
        .select()
        .from(chatPublications)
        .where(
          and(
            eq(chatPublications.companyId, publication.companyId),
            eq(chatPublications.commentId, publication.commentId),
            eq(chatPublications.state, "published"),
            eq(
              chatPublications.idempotencyKey,
              inboundWakePublicationKey(
                key.wakeId,
                "queued",
                key.endpointId,
                key.conversationId,
              ),
            ),
          ),
        );
      if (!prior || !(await inboundQueueNoticeStillVisible(tx, prior)))
        return false;
    }
    try {
      const context = await currentInboundWakeNotice(
        tx,
        actions[0]!,
        key.state !== "queued",
      );
      return context?.ownerId === key.wakeId && context.state === key.state;
    } catch (error) {
      if (isExternalActionAuthorizationChange(error)) return false;
      if (isExternalChatWaitAuthorizationContention(error))
        throw new NativeChatReviewPresentationContentionError();
      throw error;
    }
  }
  return { enqueueInboundWakeupPublications, loadInboundWakeNoticeScopes, reconcileInboundWakeNotices, authorizeInboundWakePublication };
}

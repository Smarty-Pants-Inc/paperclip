import { and, asc, desc, eq, getTableColumns, inArray, isNotNull, ne, sql, type SQL } from "drizzle-orm";
import { agents, issueComments, issueReadStates, issues, type Db } from "@paperclipai/db";
import { isUuidLike, normalizeAgentUrlKey, type IssueDisplayStatus } from "@paperclipai/shared";
import { issueDisplayStatusSql } from "./issue-display-status.js";
import { markdownToPlainText } from "chat";
import { redactCurrentUserText } from "../log-redaction.js";
import { instanceSettingsService } from "./instance-settings.js";
import { chatPreviewRegistryLateral, createRunSecretRedactionRegistry, type ChatPreviewRegistryRead } from "./run-secret-redaction.js";

export type ConversationReadStateFields = {
  isUnreadForMe: boolean;
  unreadMessageCount: number;
  lastExternalCommentAt: Date | null;
  myLastTouchAt: Date | null;
  /** The newest message's masked plain text (any non-system author), at most 240 characters; null when none or masking fails. */
  latestMessagePreview: string | null;
};

type DbTransaction = Parameters<Parameters<Db["transaction"]>[0]>[0];
type IssueRow = typeof issues.$inferSelect;

function toDateOrNull(value: unknown): Date | null {
  if (value instanceof Date) return value;
  if (typeof value === "string" || typeof value === "number") {
    const parsed = new Date(value);
    return Number.isNaN(parsed.getTime()) ? null : parsed;
  }
  return null;
}

function buildConversationCommentLaterals(
  db: Db,
  companyId: string,
  issueIdColumn: SQL.Aliased<string> | typeof issues.id | SQL<string>,
  guardCondition?: SQL,
) {
  // The preview reads the newest message from any non-system author; the counts read agent messages only.
  const previewCommentFilters = [
    ...(guardCondition ? [guardCondition] : []),
    eq(issueComments.companyId, companyId),
    eq(issueComments.issueId, issueIdColumn),
    sql`${issueComments.deletedAt} is null`,
    sql`${issueComments.authorType} is distinct from 'system'`,
    sql`${issueComments.presentation} ->> 'kind' is distinct from 'system_notice'`,
    eq(issueComments.origin, "comment"),
  ];
  const baseCommentFilters = [
    ...previewCommentFilters,
    sql`${issueComments.authorAgentId} is not null`,
  ];

  const latestExternalComment = db
    .select({
      createdAt: issueComments.createdAt,
    })
    .from(issueComments)
    .where(and(...baseCommentFilters))
    .orderBy(desc(issueComments.createdAt))
    .limit(1)
    .as("latest_external_comment");

  const unreadMessages = db
    .select({
      unreadCount: sql<number>`count(*)::int`.as("unread_count"),
    })
    .from(issueComments)
    .where(
      and(
        sql`${latestExternalComment.createdAt} > coalesce(${issueReadStates.lastReadAt}, to_timestamp(0))`,
        ...baseCommentFilters,
        sql`${issueComments.createdAt} > coalesce(${issueReadStates.lastReadAt}, to_timestamp(0))`,
      ),
    )
    .as("unread_messages");

  // Only the newest body is read; history is counted without reading bodies.
  const newestMessage = db
    .select({
      body: issueComments.body,
    })
    .from(issueComments)
    .where(and(...previewCommentFilters))
    .orderBy(desc(issueComments.createdAt), desc(issueComments.id))
    .limit(1)
    .as("newest_message");

  // The preview's secret registries come with the same read: a preview costs no statement of its own.
  const previewRegistry = chatPreviewRegistryLateral(db, companyId, issueIdColumn as SQL | typeof issues.id);

  return { latestExternalComment, unreadMessages, newestMessage, previewRegistry };
}

// Stock's notification order: exact registry values on the untouched body, then the username mask;
// flatten the complete text before cutting (a cut can split a secret). No raw fallback when masking,
// registry resolution or flattening fails, and a failed settings read only omits previews.
async function maskLatestMessagePreviews(
  db: Db,
  companyId: string,
  rows: Array<{ issueId: string; body: string | null | undefined; registry: ChatPreviewRegistryRead }>,
): Promise<Map<string, string | null>> {
  const withBody = rows.filter((row): row is { issueId: string; body: string; registry: ChatPreviewRegistryRead } => typeof row.body === "string");
  if (!withBody.length) return new Map();
  // Settled once; a failed settings read only omits previews (inside the fail-closed try below).
  const general = instanceSettingsService(db).getGeneral().then(settings => settings, () => null);
  const redactions = createRunSecretRedactionRegistry(db);
  return new Map(await Promise.all(withBody.map(async (row) => {
    try {
      const settings = await general;
      if (!settings) return [row.issueId, null] as const;
      const redacted = await redactions.redactForChatPreviewFromRegistry(row.registry, row.body);
      const masked = redactCurrentUserText(redacted, { enabled: settings.censorUsernameInLogs });
      const plain = markdownToPlainText(masked).replace(/\s+/g, " ").trim();
      return [row.issueId, [...plain].slice(0, 240).join("")] as const;
    } catch {
      return [row.issueId, null] as const;
    }
  })));
}

function attachReadState<T extends object>(
  item: T,
  latest: unknown,
  unreadCount: unknown,
  lastReadAt: unknown = null,
  latestMessagePreview: string | null = null,
): T & ConversationReadStateFields {
  const normalizedCount = Number(unreadCount ?? 0);
  return {
    ...item,
    isUnreadForMe: normalizedCount > 0,
    unreadMessageCount: normalizedCount,
    lastExternalCommentAt: toDateOrNull(latest),
    myLastTouchAt: toDateOrNull(lastReadAt),
    latestMessagePreview,
  };
}

function sqlNormalizedAgentUrlKey() {
  return sql<string>`coalesce(nullif(trim(both '-' from regexp_replace(translate(replace(replace(${agents.name}, chr(304), 'i-'), chr(8490), 'k'), 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz'), '[^a-z0-9]+', '-', 'g')), ''), ${agents.id}::text)`;
}

export async function withConversationReadState<T extends { id: string }>(
  db: Db,
  companyId: string,
  userId: string,
  conversations: T[],
): Promise<Array<T & ConversationReadStateFields>> {
  if (!conversations.length) return [];
  const uniqueIds = [...new Set(conversations.map((chat) => chat.id))];
  const { latestExternalComment, unreadMessages, newestMessage, previewRegistry } = buildConversationCommentLaterals(
    db,
    companyId,
    issues.id,
  );
  const rows = await db
    .select({
      issueId: issues.id,
      latest: latestExternalComment.createdAt,
      unreadMessageCount: sql<number>`coalesce(${unreadMessages.unreadCount}, 0)::int`.mapWith(Number),
      lastReadAt: issueReadStates.lastReadAt,
      latestMessageBody: newestMessage.body,
      previewRegistryRunCount: previewRegistry.runCount,
      previewRegistrySnapshots: previewRegistry.snapshots,
    })
    .from(issues)
    .leftJoin(
      issueReadStates,
      and(
        eq(issueReadStates.companyId, companyId),
        eq(issueReadStates.issueId, issues.id),
        eq(issueReadStates.userId, userId),
      ),
    )
    .leftJoinLateral(latestExternalComment, sql`true`)
    .leftJoinLateral(unreadMessages, sql`true`)
    .leftJoinLateral(newestMessage, sql`true`)
    .leftJoinLateral(previewRegistry, sql`true`)
    .where(and(eq(issues.companyId, companyId), inArray(issues.id, uniqueIds)));
  const byId = new Map(rows.map((row) => [row.issueId, row]));
  const previews = await maskLatestMessagePreviews(db, companyId,
    rows.map((row) => ({ issueId: row.issueId, body: row.latestMessageBody,
      registry: { runCount: row.previewRegistryRunCount, snapshots: row.previewRegistrySnapshots } })));
  return conversations.map((chat) => {
    const state = byId.get(chat.id);
    return attachReadState(chat, state?.latest ?? null, state?.unreadMessageCount ?? 0, state?.lastReadAt ?? null,
      previews.get(chat.id) ?? null);
  });
}

export async function listConversationsWithReadState(
  db: Db,
  input: {
    companyId: string;
    userId: string;
    readCondition: SQL<boolean>;
  },
): Promise<Array<IssueRow & ConversationReadStateFields>> {
  const { companyId, userId, readCondition } = input;
  const { latestExternalComment, unreadMessages, newestMessage, previewRegistry } = buildConversationCommentLaterals(
    db,
    companyId,
    issues.id,
  );
  const rows = await db
    .select({
      issue: getTableColumns(issues),
      latest: latestExternalComment.createdAt,
      unreadMessageCount: sql<number>`coalesce(${unreadMessages.unreadCount}, 0)::int`.mapWith(Number),
      lastReadAt: issueReadStates.lastReadAt,
      latestMessageBody: newestMessage.body,
      previewRegistryRunCount: previewRegistry.runCount,
      previewRegistrySnapshots: previewRegistry.snapshots,
    })
    .from(issues)
    .leftJoin(
      issueReadStates,
      and(
        eq(issueReadStates.companyId, companyId),
        eq(issueReadStates.issueId, issues.id),
        eq(issueReadStates.userId, userId),
      ),
    )
    .leftJoinLateral(latestExternalComment, sql`true`)
    .leftJoinLateral(unreadMessages, sql`true`)
    .leftJoinLateral(newestMessage, sql`true`)
    .leftJoinLateral(previewRegistry, sql`true`)
    .where(
      and(
        eq(issues.companyId, companyId),
        eq(issues.conversationUserId, userId),
        isNotNull(issues.conversationAgentId),
        readCondition,
      ),
    )
    .orderBy(desc(issues.updatedAt), asc(issues.id));

  const previews = await maskLatestMessagePreviews(db, companyId,
    rows.map((row) => ({ issueId: row.issue.id, body: row.latestMessageBody,
      registry: { runCount: row.previewRegistryRunCount, snapshots: row.previewRegistrySnapshots } })));
  return rows.map((row) => attachReadState(row.issue, row.latest, row.unreadMessageCount, row.lastReadAt,
    previews.get(row.issue.id) ?? null));
}

export type ProjectedConversationIssue = Omit<IssueRow, "claimTokenHash"> & {
  claimTokenHash: null;
  displayStatus: IssueDisplayStatus;
  externalConversationState: "active" | "waiting" | null;
};

export type ResolvedConversationByAgentRef =
  | { status: "not_found" }
  | { status: "ambiguous" }
  | {
      status: "found";
      agent: { id: string; name: string; companyId: string; adapterType: string; adapterConfig: unknown; runtimeConfig: unknown };
      conversation: (IssueRow & ConversationReadStateFields) | null;
      projectedIssue?: ProjectedConversationIssue | null;
      readable: boolean;
    };

/** The company's agents an address can mean. Two: the address is ambiguous. Null: it names none. */
function matchAgentRef(db: Db | DbTransaction, companyId: string, agentRef: string) {
  const raw = agentRef.trim();
  if (raw.length === 0) return null;

  const uuidLookup = isUuidLike(raw);
  const urlKey = uuidLookup ? null : normalizeAgentUrlKey(raw);
  if (!uuidLookup && !urlKey) return null;

  return db.$with("matched_agents").as(
    uuidLookup
      ? db
          .select({
            id: agents.id,
            name: agents.name,
            companyId: agents.companyId,
            // The chat route warms a native Pi agent's gateway model list from these.
            adapterType: agents.adapterType,
            adapterConfig: agents.adapterConfig,
            runtimeConfig: agents.runtimeConfig,
          })
          .from(agents)
          .where(and(eq(agents.id, raw), eq(agents.companyId, companyId)))
          .limit(1)
      : db
          .select({
            id: agents.id,
            name: agents.name,
            companyId: agents.companyId,
            // The chat route warms a native Pi agent's gateway model list from these.
            adapterType: agents.adapterType,
            adapterConfig: agents.adapterConfig,
            runtimeConfig: agents.runtimeConfig,
          })
          .from(agents)
          .where(
            and(
              eq(agents.companyId, companyId),
              ne(agents.status, "terminated"),
              eq(sqlNormalizedAgentUrlKey(), urlKey!),
            ),
          )
          .limit(2),
  );
}

export async function getConversationByAgentRefWithReadState(
  db: Db,
  input: {
    companyId: string;
    userId: string;
    agentRef: string;
    readCondition: SQL<boolean>;
    includeIssueProjections?: boolean;
  },
): Promise<ResolvedConversationByAgentRef> {
  const { companyId, userId, readCondition, includeIssueProjections = false } = input;
  const matchedAgents = matchAgentRef(db, companyId, input.agentRef);
  if (!matchedAgents) return { status: "not_found" };

  const { latestExternalComment, unreadMessages, newestMessage, previewRegistry } = buildConversationCommentLaterals(
    db,
    companyId,
    issues.id,
    isNotNull(issues.id),
  );

  const rows = await db
    .with(matchedAgents)
    .select({
      agentId: matchedAgents.id,
      agentName: matchedAgents.name,
      agentCompanyId: matchedAgents.companyId,
      agentAdapterType: matchedAgents.adapterType,
      agentAdapterConfig: matchedAgents.adapterConfig,
      agentRuntimeConfig: matchedAgents.runtimeConfig,
      issue: getTableColumns(issues),
      readable: sql<boolean>`case when ${issues.id} is null then false else coalesce(${readCondition}, false) end`,
      latest: latestExternalComment.createdAt,
      unreadMessageCount: sql<number>`coalesce(${unreadMessages.unreadCount}, 0)::int`.mapWith(Number),
      lastReadAt: issueReadStates.lastReadAt,
      latestMessageBody: newestMessage.body,
      previewRegistryRunCount: previewRegistry.runCount,
      previewRegistrySnapshots: previewRegistry.snapshots,
      ...(includeIssueProjections
        ? {
            displayStatus: sql<IssueDisplayStatus | null>`case when ${issues.id} is null then null else (${issueDisplayStatusSql()}) end`,
          }
        : {}),
    })
    .from(matchedAgents)
    .leftJoin(
      issues,
      and(
        eq(issues.companyId, companyId),
        eq(issues.conversationAgentId, matchedAgents.id),
        eq(issues.conversationUserId, userId),
      ),
    )
    .leftJoin(
      issueReadStates,
      and(
        isNotNull(issues.id),
        eq(issueReadStates.companyId, companyId),
        eq(issueReadStates.issueId, issues.id),
        eq(issueReadStates.userId, userId),
      ),
    )
    .leftJoinLateral(latestExternalComment, sql`true`)
    .leftJoinLateral(unreadMessages, sql`true`)
    .leftJoinLateral(newestMessage, sql`true`)
    .leftJoinLateral(previewRegistry, sql`true`);

  if (rows.length === 0) return { status: "not_found" };
  if (rows.length > 1) return { status: "ambiguous" };

  const row = rows[0]!;
  const agent = { id: row.agentId, name: row.agentName, companyId: row.agentCompanyId, adapterType: row.agentAdapterType,
    adapterConfig: row.agentAdapterConfig as unknown, runtimeConfig: row.agentRuntimeConfig as unknown };
  if (!row.issue?.id) {
    return {
      status: "found",
      agent,
      conversation: null,
      ...(includeIssueProjections ? { projectedIssue: null } : {}),
      readable: false,
    };
  }

  let projectedIssue: ProjectedConversationIssue | undefined;
  if (includeIssueProjections) {
    const { claimTokenHash: _claimTokenHash, ...publicIssue } = row.issue;
    projectedIssue = {
      ...publicIssue,
      claimTokenHash: null,
      displayStatus: (row as { displayStatus?: IssueDisplayStatus | null }).displayStatus ?? (row.issue.status as IssueDisplayStatus),
      externalConversationState: null,
    };
  }

  const previews = row.readable
    ? await maskLatestMessagePreviews(db, companyId, [{ issueId: row.issue.id, body: row.latestMessageBody,
      registry: { runCount: row.previewRegistryRunCount, snapshots: row.previewRegistrySnapshots } }])
    : new Map<string, string | null>();
  return {
    status: "found",
    agent,
    readable: Boolean(row.readable),
    conversation: attachReadState(row.issue, row.latest, row.unreadMessageCount, row.lastReadAt,
      previews.get(row.issue.id) ?? null),
    ...(includeIssueProjections ? { projectedIssue } : {}),
  };
}

/** The person's own chat at an address, without its messages. Null: none, or none they may read. */
export async function findReadableOwnConversation(
  db: Db | DbTransaction,
  input: { companyId: string; userId: string; agentRef: string; readCondition: SQL<boolean> },
): Promise<{ agentId: string; conversationId: string } | null> {
  const matchedAgents = matchAgentRef(db, input.companyId, input.agentRef);
  if (!matchedAgents) return null;
  const rows = await db.with(matchedAgents)
    .select({ agentId: matchedAgents.id, conversationId: issues.id, readable: sql<boolean>`coalesce(${input.readCondition}, false)` })
    .from(matchedAgents)
    .leftJoin(issues, and(eq(issues.companyId, input.companyId), eq(issues.conversationAgentId, matchedAgents.id), eq(issues.conversationUserId, input.userId)));
  const [row] = rows;
  return rows.length === 1 && row.conversationId && row.readable ? { agentId: row.agentId, conversationId: row.conversationId } : null;
}

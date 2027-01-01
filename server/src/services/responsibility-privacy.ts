import { and, eq, sql, type SQL } from "drizzle-orm";
import { activityLog, heartbeatRuns, issueComments, issueDocuments, issues, type Db } from "@paperclipai/db";
import { isUuidLike, PRIMARY_AGENT_LINK_ORIGIN_KIND } from "@paperclipai/shared";
import { textAsUuid } from "../database-id-filter.js";
import type { AuthorizationActor } from "./authorization.js";
import { isCloudSupportSession, isSkillTestTaskHiddenFrom } from "./cloud-support-session.js";

const conversationKinds = [
  "responsibility_dashboard",
  "responsibility_bar",
  "responsibility_status_update",
  "automation_conversation",
  "onboarding_chat",
  // The private thread of a person's primary agent link: only the person and the primary agent assigned to it read it.
  PRIMARY_AGENT_LINK_ORIGIN_KIND,
] as const;
export function isPersonalDashboardConversation(kind: string | null) {
  return kind !== null && (conversationKinds as readonly string[]).includes(kind);
}

/**
 * Fork: the primary agent of a company's owner reads every task in that company. The private thread of a person's
 * primary agent link is the one kind that rule leaves out: only that person and their own agent there read it.
 */
export function ownerRuleCoversTask(issue: { originKind?: string | null } | null | undefined) {
  return issue?.originKind !== PRIMARY_AGENT_LINK_ORIGIN_KIND;
}
export const ownerRuleCoversTaskCondition = sql<boolean>`${issues.originKind} is distinct from ${sql.raw(`'${PRIMARY_AGENT_LINK_ORIGIN_KIND}'`)}`;

const contextTaskId = (key: "issueId" | "taskId") => sql`case when ${heartbeatRuns.contextSnapshot}->>${sql.raw(`'${key}'`)}
  ~* '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$' then (${heartbeatRuns.contextSnapshot}->>${sql.raw(`'${key}'`)})::uuid end`;
/**
 * Fork: the link thread a stored run works on, or null when its task is no such thread. Only a run on a link thread reads it
 * (`linkThreadId` in responsibility-privacy.ts). A run's task stands in one of four places, asked in the order a send asks them.
 */
export const runLinkThreadId = sql<string | null>`(select t.id from ${issues} t where t.company_id = ${heartbeatRuns.companyId}
  and t.id = coalesce(${heartbeatRuns.nativeIssueId}, ${heartbeatRuns.issueId}, ${contextTaskId("issueId")}, ${contextTaskId("taskId")})
  and t.origin_kind = ${sql.raw(`'${PRIMARY_AGENT_LINK_ORIGIN_KIND}'`)})`;

/**
 * Fork: an agent with the link thread its stored run works on, the only one it reads; null when it names no run of its own that is
 * going. One read by the run's id, before the tasks are read. Asked about one task that is no such thread, it costs nothing.
 */
export async function withRunLinkThread(db: Pick<Db, "select">, actor: AuthorizationActor, issue?: { originKind?: string | null }): Promise<AuthorizationActor> {
  if (actor.type !== "agent" || actor.linkThreadId !== undefined || (issue && ownerRuleCoversTask(issue))) return actor;
  const { companyId, agentId, runId } = actor;
  const [run] = companyId && agentId && runId && [companyId, agentId, runId].every(isUuidLike)
    ? await db.select({ linkThreadId: runLinkThreadId }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId), eq(heartbeatRuns.agentId, agentId),
        eq(heartbeatRuns.status, "running"))) : [];
  return { ...actor, linkThreadId: run?.linkThreadId ?? null };
}

export type DashboardConversationFields = {
  id?: string | null;
  originKind?: string | null;
  originId?: string | null;
  responsibleUserId?: string | null;
  assigneeAgentId?: string | null;
};

/** Fork: a key, or an assistant connection, that acts as a person. A person's link thread opens to the person signed in, not to these. */
export function actsForThePerson(actor: { type: string; source?: unknown }) {
  return actor.type === "board" && ["mcp_oauth", "board_key", "cloud_control"].includes(String(actor.source ?? ""));
}

export function dashboardConversationReadable(actor: AuthorizationActor, issue: DashboardConversationFields) {
  if (isSkillTestTaskHiddenFrom(actor, issue)) return false;
  if (!isPersonalDashboardConversation(issue.originKind ?? null)) return true;
  if (actor.inboxDelegate && !ownerRuleCoversTask(issue) && !dashboardConversationReadable(actor.inboxDelegate, issue)) return false;
  const ownerId = issue.originKind === "responsibility_dashboard" ? issue.originId : issue.responsibleUserId;
  if (!ownerId) return false;
  if (actor.type === "board") return actor.userId === ownerId && (ownerRuleCoversTask(issue) || !actsForThePerson(actor));
  return actor.type === "agent" && !!issue.assigneeAgentId && actor.agentId === issue.assigneeAgentId
    && (ownerRuleCoversTask(issue) || (!!issue.id && actor.linkThreadId === issue.id))
    && (!actor.onBehalfOfUserId || actor.onBehalfOfUserId === ownerId)
    && (!actor.authorizingUserId || actor.authorizingUserId === ownerId);
}

const personalConversationKinds = sql.join(
  conversationKinds.map((kind) => sql.raw(`'${kind.replaceAll("'", "''")}'`)),
  sql`, `,
);

// Prepared board reads only: delegates and keys use the full actor predicate below.
export function dashboardConversationConditionForBoard(
  userId: string | ReturnType<typeof sql.placeholder> | null,
  cloudSupportSession: boolean,
): SQL<boolean> {
  const personal = dashboardConversationCondition({ type: "board", userId: sql`${userId}` });
  return cloudSupportSession ? sql<boolean>`(${personal} and ${issues.originKind} is distinct from 'skill_test')` : personal;
}

export function dashboardConversationCondition(actor: AuthorizationActor | { type: "board"; userId: SQL }
  | { type: "agent"; agentId: SQL; linkThreadId?: never; onBehalfOfUserId?: never; authorizingUserId?: never }): SQL<boolean> {
  if ("inboxDelegate" in actor && actor.inboxDelegate) {
    const { inboxDelegate, ...person } = actor;
    return sql<boolean>`(${dashboardConversationCondition(person)} and (${ownerRuleCoversTaskCondition} or ${dashboardConversationCondition(inboxDelegate)}))`;
  }
  const owner = sql`case when ${issues.originKind} = 'responsibility_dashboard' then ${issues.originId} else ${issues.responsibleUserId} end`;
  const allowed = actor.type === "board" ? sql`${owner} = ${actor.userId ?? null} and ${actsForThePerson(actor) ? ownerRuleCoversTaskCondition : sql`true`}`
    : actor.type === "agent" ? sql`${issues.assigneeAgentId} = ${actor.agentId ?? null}
      and ${actor.linkThreadId ? sql`(${ownerRuleCoversTaskCondition} or ${issues.id} = ${actor.linkThreadId}::uuid)` : ownerRuleCoversTaskCondition}
      and ${actor.onBehalfOfUserId ? sql`${owner} = ${actor.onBehalfOfUserId}` : sql`true`}
      and ${actor.authorizingUserId ? sql`${owner} = ${actor.authorizingUserId}` : sql`true`}` : sql`false`;
  // Strictly true or false: callers like approvalReadSqlCondition and
  // executionWorkspaceReadSqlCondition negate issueReadSqlCondition.
  const personal = sql<boolean>`coalesce(${issues.originKind} not in (${personalConversationKinds}) or (${owner} is not null and ${allowed}), false)`;
  return isCloudSupportSession(actor) ? sql<boolean>`(${personal} and ${issues.originKind} is distinct from 'skill_test')` : personal;
}

// A primary agent link half is the person's own: its activity shows only to them, and the company bus carries an invalidation.
const entities = ["responsibility", "responsibility_area", "responsibility_dashboard_version", "primary_agent_link"];
export function isDashboardActivity(entityType: unknown) {
  return typeof entityType === "string" && entities.includes(entityType);
}

/** Activity without a current owner stays in the audit store and is invisible in company feeds. */
export function dashboardActivityCondition(userId?: string | null) {
  const ordinary = sql`${activityLog.entityType} not in ('responsibility', 'responsibility_area', 'responsibility_dashboard_version', 'primary_agent_link')`;
  if (!userId) return sql<boolean>`${ordinary}`;
  const entityUuid = textAsUuid(activityLog.entityId);
  return sql<boolean>`(${ordinary} or case ${activityLog.entityType}
    when 'responsibility' then exists (select 1 from responsibilities r where r.id = ${entityUuid} and r.company_id = ${activityLog.companyId} and r.owner_user_id = ${userId})
    when 'responsibility_area' then exists (select 1 from responsibility_areas a where a.id = ${entityUuid} and a.company_id = ${activityLog.companyId} and a.owner_user_id = ${userId})
    when 'responsibility_dashboard_version' then exists (select 1 from responsibility_dashboard_versions v where v.id = ${entityUuid} and v.company_id = ${activityLog.companyId} and v.owner_user_id = ${userId})
    when 'primary_agent_link' then exists (select 1 from primary_agent_links l where l.id = ${entityUuid} and l.company_id = ${activityLog.companyId} and l.user_id = ${userId})
    else false end)`;
}

/** Audit entries can refer to a conversation directly, through a comment or through a document. */
export function dashboardAuditConversationCondition(
  userId?: string | null,
  /** `actsForPerson` (fork): the reader is a key or an assistant connection of theirs, which reads no link thread. */
  options?: { joinedIssues?: boolean; actsForPerson?: boolean },
) {
  const entityUuid = textAsUuid(activityLog.entityId);
  const unownedByViewer = (alias: "i") =>
    userId
      ? sql`(${options?.actsForPerson ? sql`${sql.raw(alias)}.origin_kind = ${sql.raw(`'${PRIMARY_AGENT_LINK_ORIGIN_KIND}'`)} or ` : sql``}(case when ${sql.raw(alias)}.origin_kind = 'responsibility_dashboard' then ${sql.raw(alias)}.origin_id else ${sql.raw(alias)}.responsible_user_id end) is distinct from ${userId})`
      : sql`true`;
  const joinedUnownedByViewer = userId
    ? sql`(case when ${issues.originKind} = 'responsibility_dashboard' then ${issues.originId} else ${issues.responsibleUserId} end) is distinct from ${userId}`
    : sql`true`;

  const issueWhenBranch = options?.joinedIssues
    ? sql`not coalesce(${issues.id} is not null and ${issues.originKind} in (${personalConversationKinds}) and (${joinedUnownedByViewer}), false)`
    : sql`not exists (
        select 1
        from ${issues} i
        where i.company_id = ${activityLog.companyId}
          and i.id = ${entityUuid}
          and i.origin_kind in (${personalConversationKinds})
          and ${unownedByViewer("i")}
      )`;

  return sql<boolean>`case ${activityLog.entityType}
    when 'issue' then ${issueWhenBranch}
    when 'issue_comment' then not exists (
      select 1
      from ${issueComments} c
      inner join ${issues} i
        on i.company_id = ${activityLog.companyId}
       and i.id = c.issue_id
      where c.company_id = ${activityLog.companyId}
        and c.id = ${entityUuid}
        and i.origin_kind in (${personalConversationKinds})
        and ${unownedByViewer("i")}
    )
    when 'issue_document' then not exists (
      select 1
      from (
        select d.issue_id
        from ${issueDocuments} d
        where d.company_id = ${activityLog.companyId}
          and d.id = ${entityUuid}
        union all
        select d.issue_id
        from ${issueDocuments} d
        where d.company_id = ${activityLog.companyId}
          and d.document_id = ${entityUuid}
      ) matched_doc
      inner join ${issues} i
        on i.company_id = ${activityLog.companyId}
       and i.id = matched_doc.issue_id
      where i.origin_kind in (${personalConversationKinds})
        and ${unownedByViewer("i")}
    )
    else true end`;
}

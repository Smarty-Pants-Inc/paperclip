import { and, eq, sql } from "drizzle-orm";
import { companies, connectionGrants, toolConnections, type Db } from "@paperclipai/db";
import { logger } from "../middleware/logger.js";
import { boundedErrorFields } from "../lib/bounded-log.js";
import type { AccountWait } from "./heartbeat/connection-wait.js";

/**
 * One notice for each account that refuses every call. A person's own account is that person's matter: nobody else learns of it.
 * The account of a service account, or of somebody who has left, goes to the decision owner like a shared one, and without one
 * to "unassigned". No notice names a task.
 */
export async function accountRefusalNotices(db: Db, companyId: string, userId: string | null | undefined) {
  try {
    return await db.transaction(async tx => readNotices(tx as unknown as Db, companyId, userId ?? null));
  } catch (error) {
    logger.warn(boundedErrorFields(error), "Account refusal notices unavailable");
    return [];
  }
}

async function readNotices(db: Db, companyId: string, viewer: string | null) {
  const serves = (user: unknown) => sql`coalesce(${user} = any(${companies.serviceAccountUserIds}), false)`;
  const accounts = await db.select({
    connectionId: toolConnections.id, name: toolConnections.name,
    wait: sql<AccountWait>`${toolConnections.config}->'aiRefusals'->(${connectionGrants.id}::text)`,
    onHold: sql<boolean>`${toolConnections.config} ? 'aiWorkHold'`,
    waiting: sql<number>`(select count(distinct r.issue_id)::int from heartbeat_runs r
      where r.company_id = ${connectionGrants.companyId} and r.status = 'scheduled_retry'
        and r.result_json #>> '{connectionWait,grantId}' = ${connectionGrants.id}::text)`,
    ownerUserId: sql<string | null>`case when ${connectionGrants.kind} = 'user' and not ${serves(connectionGrants.subjectUserId)}
      and exists (select 1 from company_memberships m where m.company_id = ${companies.id} and m.principal_type = 'user'
        and m.principal_id = ${connectionGrants.subjectUserId} and m.status = 'active') then ${connectionGrants.subjectUserId} end`,
    decisionOwnerUserId: sql<string | null>`case when not ${serves(companies.defaultDecisionOwnerUserId)} then ${companies.defaultDecisionOwnerUserId} end`,
    viewerMayUse: sql<boolean>`${connectionGrants.kind} = 'organization' and (not exists (select 1 from connection_grant_members m
      where m.company_id = ${connectionGrants.companyId} and m.grant_id = ${connectionGrants.id}) or exists (select 1 from connection_grant_members m
      where m.company_id = ${connectionGrants.companyId} and m.grant_id = ${connectionGrants.id} and m.subject_type = 'user' and m.subject_id = ${viewer}))`,
  }).from(connectionGrants).innerJoin(toolConnections, and(eq(toolConnections.companyId, connectionGrants.companyId),
    eq(toolConnections.id, connectionGrants.connectionId))).innerJoin(companies, eq(companies.id, connectionGrants.companyId))
    .where(and(eq(connectionGrants.companyId, companyId), eq(connectionGrants.status, "active"),
      eq(toolConnections.connectionPurpose, "ai"), eq(toolConnections.status, "active"), eq(toolConnections.enabled, true),
      sql`${toolConnections.config}->'aiRefusals'->(${connectionGrants.id}::text)->'open' = 'true'::jsonb`));
  return accounts.filter(row => row.ownerUserId ? row.ownerUserId === viewer
    : !row.decisionOwnerUserId || row.decisionOwnerUserId === viewer || row.viewerMayUse)
    .map(row => ({
      connectionId: row.connectionId, name: row.name, ownerUserId: row.ownerUserId, id: row.wait.id, at: new Date(row.wait.since),
      text: [
        `Tasks and chats waiting: ${row.waiting}.`,
        row.onHold ? "New work on this account is on hold, so Paperclip doesn't try it again until the hold is lifted."
          : "About every 15 minutes, Paperclip tries one of them. Once the account answers, they all continue by themselves. "
            + "If it keeps refusing, reconnect it or switch to another account.",
      ].join(" "),
    }));
}

// Fork: authorize a signed-in board event against one database snapshot.
import { companyMemberships, heartbeatRuns, instanceUserRoles, issues, type Db } from "@paperclipai/db";
import { and, eq, isNotNull, or, sql } from "drizzle-orm";
import { retryIdempotentDatabaseOperation } from "../database-retry.js";
import { memberIssueReadSqlCondition } from "../services/authorization.js";
import { preparedStatements } from "../services/prepared-statements.js";
import { dashboardConversationCondition } from "../services/responsibility-privacy.js";

// Only the SQL template is shared. The member predicate depends on privacy mode.
const sessionEventRead = preparedStatements((db: Db, mode: "off" | "enforce") => {
  const userId = sql`viewer.user_id`;
  const companyId = sql`viewer.company_id`;
  const admin = isNotNull(instanceUserRoles.id);
  // Instance admins bypass issue privacy, never personal conversation ownership.
  const personal = dashboardConversationCondition({ type: "board", userId });
  const readable = mode === "off" ? personal
    : sql`case when ${admin} then ${personal} else ${memberIssueReadSqlCondition(userId)} end`;
  return db.select({
    runId: heartbeatRuns.id,
    scopeKind: heartbeatRuns.scopeKind,
    boundIssueId: heartbeatRuns.issueId,
    visibleIssueId: issues.id,
    parentId: issues.parentId,
  })
    .from(sql`(select ${sql.placeholder("userId")}::text as user_id, ${sql.placeholder("companyId")}::uuid as company_id) viewer`)
    .leftJoin(instanceUserRoles, and(eq(instanceUserRoles.userId, userId), eq(instanceUserRoles.role, "instance_admin")))
    .leftJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, sql.placeholder("runId"))))
    .leftJoin(issues, and(eq(issues.companyId, companyId),
      or(eq(issues.id, heartbeatRuns.issueId), eq(issues.id, sql.placeholder("issueId"))), readable))
    .where(or(admin, sql`exists (select 1 from ${companyMemberships} m
      where m.company_id = ${companyId} and m.principal_type = 'user'
        and m.principal_id = ${userId} and m.status = 'active')`))
    .prepare(`live_session_event_${mode}`);
});

export async function readLiveSessionEvent(db: Db, mode: "off" | "enforce", input: {
  userId: string; companyId: string; runId: string | null; issueId: string | null;
}) {
  const rows = await retryIdempotentDatabaseOperation(() => sessionEventRead(db, mode).execute(input));
  const [row] = rows;
  if (!row) return null;
  // The payload and the run may name different tasks. Require both, and take
  // navigation hints only from the run's own task, not the payload's task.
  if (input.issueId && !rows.some(r => r.visibleIssueId === input.issueId)) return null;
  if (!input.runId) return { run: undefined };
  if (!row.runId) return null;
  const bound = rows.find(r => r.visibleIssueId && r.visibleIssueId === row.boundIssueId);
  if (row.scopeKind !== "company" && !bound) return null;
  return { run: { issueId: row.boundIssueId, parentId: bound?.parentId ?? null } };
}

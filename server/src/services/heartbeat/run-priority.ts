import type { Db } from "@paperclipai/db";
import { sql, type SQLWrapper } from "drizzle-orm";
import { inUuidArray } from "../../database-id-filter.js";

/** Dispatch only. Inputs are task IDs from company-scoped issue reads. Walk forward
 * once per reachable task, not once per start sharing the same chain. UNION has
 * no root or depth column, so a cycle also ends. Only terminal tasks cut the walk.
 * Keep the indexed edge lookup inside the recursion (no table scan per level). */
const reachedIssuesSql = (roots: SQLWrapper) => sql`with recursive reached as (
      select company_id, id, status, priority from issues
      where ${roots} and status not in ('done', 'cancelled')
      union
      select w.* from reached b cross join lateral (
        select i.company_id, i.id, i.status, i.priority
        from issue_relations r join issues i on i.company_id = r.company_id and i.id = r.related_issue_id
        where r.company_id = b.company_id and r.issue_id = b.id and r.type = 'blocks'
          and i.status not in ('done', 'cancelled')
        offset 0
      ) w
    )`;

const openWaiterPriority = sql`case when w.status in ('todo','in_progress','in_review','blocked') then w.priority end`;

/** The sweep compares individual runs in SQL. Include the root even when it
 * cannot lend its own priority to others, just as the slot line does. */
export function taskRankSql(issueId: SQLWrapper, priority: SQLWrapper) {
  const rank = (value: SQLWrapper) => sql`case ${value} when 'critical' then 1 when 'high' then 2 when 'low' then 4 else 3 end`;
  return sql`least(${rank(priority)}, (${reachedIssuesSql(sql`id = ${issueId}`)}
    select min(${rank(sql`w.priority`)}) from reached w where ${openWaiterPriority} is not null))`;
}

export const HOLDS_MANY = 3;

/** Only blocked tasks count toward this lift. Stop after three distinct tasks,
 * even for a cycle or a long shared chain. */
function holdsMany(root: string, blocked: Map<string, string[]>) {
  const seen = new Set<string>(), pending = [root];
  while (pending.length) {
    for (const id of blocked.get(pending.pop()!) ?? []) {
      if (seen.has(id)) continue;
      seen.add(id);
      if (seen.size >= HOLDS_MANY) return true;
      pending.push(id);
    }
  }
  return false;
}

export async function waitingPriorities(db: Db, ids: string[], many?: Set<string>) {
  const result = new Map<string, string>();
  if (!ids.length) return result;
  const edges = await db.execute<{ blocker: string; waiter: string; blocked: boolean; priority: string | null }>(sql`
    ${reachedIssuesSql(inUuidArray(sql`id`, ids))}
    select b.id as blocker, w.id as waiter, w.status = 'blocked' as blocked, ${openWaiterPriority} as priority
    from reached b join issue_relations r on r.company_id = b.company_id and r.issue_id = b.id and r.type = 'blocks'
    join reached w on w.company_id = r.company_id and w.id = r.related_issue_id`);

  // Propagate backwards, strongest first: the first visit settles each blocker.
  // A parked task passes a rank through but never supplies one of its own.
  const blockers = new Map<string, string[]>(), blockedBy = new Map<string, string[]>();
  const add = (map: Map<string, string[]>, key: string, id: string) => {
    const list = map.get(key);
    if (list) list.push(id);
    else map.set(key, [id]);
  };
  for (const { blocker, waiter, blocked } of edges) {
    add(blockers, waiter, blocker);
    if (many && blocked) add(blockedBy, blocker, waiter);
  }
  if (many) for (const id of ids) if (holdsMany(id, blockedBy)) many.add(id);
  for (const priority of ["critical", "high", "medium"]) {
    const pending = edges.filter(edge => edge.priority === priority).map(edge => edge.blocker);
    while (pending.length) {
      const id = pending.pop()!;
      if (result.has(id)) continue;
      result.set(id, priority);
      for (const blocker of blockers.get(id) ?? []) pending.push(blocker);
    }
  }
  return result;
}

/** Only the queue's projections change, never the stored priority. */
export async function rankQueuedIssues(db: Db, rows: { id: string; priority: string }[]) {
  const ranks = await waitingPriorities(db, rows.filter(row => row.priority !== "critical").map(row => row.id));
  for (const row of rows) {
    const rank = ranks.get(row.id);
    if (rank && issueRunPriorityRank(rank) < issueRunPriorityRank(row.priority)) row.priority = rank;
  }
}

export function issueRunPriorityRank(priority: string | null | undefined) {
  switch (priority) {
    case "critical": return 0;
    case "high": return 1;
    case "medium": return 2;
    case "low": return 3;
    default: return 4;
  }
}

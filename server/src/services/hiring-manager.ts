import { and, eq, inArray, isNull, ne, notInArray } from "drizzle-orm";
import { activityLog, agents, issues, type Db } from "@paperclipai/db";

/** Why an agent was refused an action that the target's current hiring manager may take. */
export const NOT_CURRENT_HIRING_MANAGER = "You did not hire the agent, or it no longer reports directly to you.";
export const INTERRUPT_DENIAL =
  "Only a board user or the hiring manager of the run's agent can interrupt an active run from an issue comment.";

/** Longest chain of retired hirers followed back to the manager. */
const MAX_RETIRED_HIRER_DEPTH = 20;

async function hirersOf(db: Db, companyId: string, agentIds: string[]) {
  const rows = await db.selectDistinct({ hirerId: activityLog.actorId }).from(activityLog).where(and(
    eq(activityLog.companyId, companyId), eq(activityLog.entityType, "agent"), inArray(activityLog.entityId, agentIds),
    inArray(activityLog.action, ["agent.hire_created", "agent.created"]), eq(activityLog.actorType, "agent"),
  ));
  return rows.map((row) => row.hirerId);
}

/**
 * The server-written hire record (actor = the hiring agent, which agents cannot
 * edit) names the manager as the target's hirer. When the target's hirer is
 * terminated, the hirer's own hire record is followed, so a manager keeps
 * authority over the reports it took back from a retired hire.
 */
async function hiredBy(db: Db, companyId: string, managerId: string, targetId: string) {
  let frontier = [targetId];
  const seen = new Set(frontier);
  for (let depth = 0; depth < MAX_RETIRED_HIRER_DEPTH && frontier.length > 0; depth++) {
    const hirerIds = (await hirersOf(db, companyId, frontier)).filter((id) => !seen.has(id));
    if (hirerIds.includes(managerId)) return true;
    if (hirerIds.length === 0) return false;
    hirerIds.forEach((id) => seen.add(id));
    const retired = await db.select({ id: agents.id }).from(agents).where(and(
      eq(agents.companyId, companyId), inArray(agents.id, hirerIds), eq(agents.status, "terminated"),
    ));
    frontier = retired.map((row) => row.id);
  }
  return false;
}

/**
 * True when an agent actor hired the target agent and the target still reports
 * directly to it in the same company. An agent with configure rights can change
 * `reportsTo`, so that alone is not enough. This reads a snapshot: the command
 * must recheck it when it commits (holdsHiringManagerAuthority).
 */
export async function isHiringManagerOf(
  db: Db,
  actor: Express.Request["actor"],
  target: { id: string; companyId: string; reportsTo: string | null } | null | undefined,
) {
  if (actor.type !== "agent" || !actor.agentId || !target || actor.companyId !== target.companyId) return false;
  if (target.reportsTo !== actor.agentId || (actor.keyScope && actor.keyScope.kind !== "standard")) return false;
  return hiredBy(db, target.companyId, actor.agentId, target.id);
}

/**
 * The same relationship, read inside the caller's transaction with the target
 * row share-locked: a re-point takes a conflicting lock on that row, so it
 * commits wholly before the caller's transition (which this then refuses) or after it.
 */
export async function holdsHiringManagerAuthority(tx: Db, companyId: string, managerId: string, targetId: string) {
  const [target] = await tx.select({ reportsTo: agents.reportsTo }).from(agents)
    .where(and(eq(agents.id, targetId), eq(agents.companyId, companyId))).for("share");
  return target?.reportsTo === managerId && hiredBy(tx, companyId, managerId, targetId);
}

/**
 * Work a hiring manager must hand back before it retires its hire: open tasks
 * still assigned to the hire (a chat cannot be reassigned, so chats do not
 * count) and agents that still report to it.
 */
export async function listHeldWork(db: Db, target: { id: string; companyId: string }) {
  const [openIssues, liveReports] = await Promise.all([
    db.select({ id: issues.id }).from(issues).where(and(
      eq(issues.companyId, target.companyId), eq(issues.assigneeAgentId, target.id),
      notInArray(issues.status, ["done", "cancelled"]), isNull(issues.hiddenAt), isNull(issues.conversationAgentId),
    )),
    db.select({ id: agents.id }).from(agents).where(and(
      eq(agents.companyId, target.companyId), eq(agents.reportsTo, target.id), ne(agents.status, "terminated"),
    )),
  ]);
  return { issueIds: openIssues.map((row) => row.id), reportIds: liveReports.map((row) => row.id) };
}

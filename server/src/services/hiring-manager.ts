import { and, eq, inArray, isNull, ne, notInArray, sql } from "drizzle-orm";
import { activityLog, agents, issues, type Db } from "@paperclipai/db";
import { conflict } from "../errors.js";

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
 * edit) names the manager as the target's hirer. When the target's hirer was
 * terminated by this manager, the hirer's own hire record is followed, so a
 * manager keeps authority over the reports it took back from a hire it retired.
 * A hirer retired by anyone else ends the walk.
 */
async function hiredBy(db: Db, companyId: string, managerId: string, targetId: string) {
  let frontier = [targetId];
  const seen = new Set(frontier);
  for (let depth = 0; depth < MAX_RETIRED_HIRER_DEPTH && frontier.length > 0; depth++) {
    const hirerIds = (await hirersOf(db, companyId, frontier)).filter((id) => !seen.has(id));
    if (hirerIds.includes(managerId)) return true;
    if (hirerIds.length === 0) return false;
    hirerIds.forEach((id) => seen.add(id));
    const retiredByManager = await db.selectDistinct({ id: activityLog.entityId }).from(activityLog).where(and(
      eq(activityLog.companyId, companyId), eq(activityLog.entityType, "agent"), inArray(activityLog.entityId, hirerIds),
      eq(activityLog.action, "agent.terminated"), eq(activityLog.actorType, "agent"), eq(activityLog.actorId, managerId),
    ));
    const retired = retiredByManager.length === 0 ? [] : await db.select({ id: agents.id }).from(agents).where(and(
      eq(agents.companyId, companyId), inArray(agents.id, retiredByManager.map((row) => row.id)), eq(agents.status, "terminated"),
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
  const openIssues = await db.select({ id: issues.id }).from(issues).where(and(
    eq(issues.companyId, target.companyId), eq(issues.assigneeAgentId, target.id),
    notInArray(issues.status, ["done", "cancelled"]), isNull(issues.hiddenAt), isNull(issues.conversationAgentId),
  ));
  const liveReports = await db.select({ id: agents.id }).from(agents).where(and(
    eq(agents.companyId, target.companyId), eq(agents.reportsTo, target.id), ne(agents.status, "terminated"),
  ));
  return { issueIds: openIssues.map((row) => row.id), reportIds: liveReports.map((row) => row.id) };
}

async function takeAgentWorkLock(tx: Db, agentId: string) {
  await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`agent-work:${agentId}`}, 0))`);
  const [agent] = await tx.select({ id: agents.id, companyId: agents.companyId, status: agents.status })
    .from(agents).where(eq(agents.id, agentId));
  return agent ?? null;
}

/**
 * Serializes work given to an agent (a task assignment or a new report) with a
 * hiring manager's retirement of that agent (assertHoldsNoWork). Call it inside
 * the writing transaction, before any row lock on the agent. Refuses work for
 * an agent that is already retired.
 */
export async function lockAgentWork(tx: Db, agentId: string) {
  const agent = await takeAgentWorkLock(tx, agentId);
  if (agent?.status === "terminated") throw conflict("This agent is retired. Choose another agent.", { code: "agent_terminated" });
}

/**
 * In the retiring transaction, under the same lock and before the agent row
 * lock: the target holds no open tasks or reports.
 */
export async function assertHoldsNoWork(tx: Db, agentId: string) {
  const target = await takeAgentWorkLock(tx, agentId);
  const held = target ? await listHeldWork(tx, target) : { issueIds: [], reportIds: [] };
  if (held.issueIds.length > 0 || held.reportIds.length > 0) {
    throw conflict("This agent still holds open tasks or reports. Reassign each task (PATCH /api/issues/:id "
      + "{assigneeAgentId}) and re-point each report (PATCH /api/agents/:id {reportsTo}), then retire it.", {
      code: "agent_holds_open_work", ...held });
  }
}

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
 * edit) names the manager as the target's hirer. Authority over a report also
 * passes to the agent that retired the report's hirer, because that agent takes
 * the report back; it passes on at each such hand-back. A hirer retired by a
 * person (or not retired) ends the walk.
 */
async function hiredBy(db: Db, companyId: string, managerId: string, targetId: string) {
  const seen = new Set([targetId]);
  let frontier = await hirersOf(db, companyId, [targetId]);
  for (let depth = 0; depth < MAX_RETIRED_HIRER_DEPTH; depth++) {
    frontier = frontier.filter((id) => !seen.has(id));
    if (frontier.includes(managerId)) return true;
    if (frontier.length === 0) return false;
    frontier.forEach((id) => seen.add(id));
    const retired = await db.select({ id: agents.id }).from(agents).where(and(
      eq(agents.companyId, companyId), inArray(agents.id, frontier), eq(agents.status, "terminated"),
    ));
    if (retired.length === 0) return false;
    const receivers = await db.selectDistinct({ id: activityLog.actorId }).from(activityLog).where(and(
      eq(activityLog.companyId, companyId), eq(activityLog.entityType, "agent"),
      inArray(activityLog.entityId, retired.map((row) => row.id)), eq(activityLog.action, "agent.terminated"),
      eq(activityLog.actorType, "agent"),
    ));
    frontier = receivers.map((row) => row.id);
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

async function takeAgentWorkLock(tx: Db, companyId: string, agentId: string, lockRow = false) {
  await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`agent-work:${agentId}`}, 0))`);
  const query = tx.select({ id: agents.id, companyId: agents.companyId, status: agents.status, lifecycleState: agents.lifecycleState })
    .from(agents).where(and(eq(agents.id, agentId), eq(agents.companyId, companyId)));
  const [agent] = await (lockRow ? query.for("update") : query);
  return agent ?? null;
}

/**
 * Serializes work given to an agent with a hiring manager's retirement of that
 * agent (assertManagerMayRetire), at writers that hold the company row first: an
 * issue create or import, a hire, a hire approval, a reportsTo change. Call it
 * inside the writing transaction, before any row lock on the agent. Refuses work
 * for an agent of this company that is already retired. Writers that lock a task
 * or channel first re-read the assignee after the write instead
 * (assertAssigneesNotRetired).
 */
export async function lockAgentWork(tx: Db, companyId: string, agentId: string) {
  const agent = await takeAgentWorkLock(tx, companyId, agentId);
  if (agent?.status === "terminated") throw conflict("This agent is retired. Choose another agent.", { code: "agent_terminated" });
}

/**
 * Call right AFTER the statement that assigns these agents, in the same
 * transaction: re-reads each assignee with the row lock its foreign key already
 * holds (FOR KEY SHARE). A hiring manager's retirement holds the agent row FOR
 * UPDATE until it commits (assertManagerMayRetire), so exactly one side wins:
 * the writer waits and then refuses a retired agent here, or the retirement
 * waits and then finds the task. No lock is taken before the write, so each
 * writer keeps its own lock order.
 */
export async function assertAssigneesNotRetired(tx: Pick<Db, "select">, companyId: string, agentIds: Array<string | null | undefined>) {
  const ids = [...new Set(agentIds.filter((id): id is string => Boolean(id)))].sort();
  if (!ids.length) return;
  const rows = await tx.select({ status: agents.status }).from(agents)
    .where(and(eq(agents.companyId, companyId), inArray(agents.id, ids))).orderBy(agents.id).for("key share");
  if (rows.some((row) => row.status === "terminated")) {
    throw conflict("This agent is retired. Choose another agent.", { code: "agent_terminated" });
  }
}

/**
 * In the manager's retiring transaction: under the work lock, and then the
 * agent row lock (the order every holder uses), the target is not retired or
 * retiring and holds no open tasks or reports. So the manager's retirement
 * record is written only when this request makes the transition; a retry after
 * another principal's retirement is refused and passes no authority on.
 */
export async function assertManagerMayRetire(tx: Db, companyId: string, agentId: string) {
  const target = await takeAgentWorkLock(tx, companyId, agentId, true);
  if (!target) return;
  if (target.status === "terminated" || ["terminating", "cleaning_up", "terminated"].includes(target.lifecycleState)) {
    throw conflict("This agent is already retired.", { code: "agent_already_retired" });
  }
  const held = await listHeldWork(tx, target);
  if (held.issueIds.length > 0 || held.reportIds.length > 0) {
    throw conflict("This agent still holds open tasks or reports. Reassign each task (PATCH /api/issues/:id "
      + "{assigneeAgentId}) and re-point each report (PATCH /api/agents/:id {reportsTo}), then retire it.", {
      code: "agent_holds_open_work", ...held });
  }
}

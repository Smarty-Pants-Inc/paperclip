import { and, eq, inArray } from "drizzle-orm";
import { activityLog, agents, type Db } from "@paperclipai/db";

/** Why an agent was refused an action that the target's current hiring manager may take. */
export const NOT_CURRENT_HIRING_MANAGER = "You did not hire the agent, or it no longer reports directly to you.";
export const INTERRUPT_DENIAL =
  "Only a board user or the hiring manager of the run's agent can interrupt an active run from an issue comment.";

/** The server-written hire record (actor = the hiring agent), which agents cannot edit. */
async function hasHireRecord(db: Db, companyId: string, managerId: string, targetId: string) {
  const hires = await db.select({ id: activityLog.id }).from(activityLog).where(and(
    eq(activityLog.companyId, companyId), eq(activityLog.entityType, "agent"), eq(activityLog.entityId, targetId),
    inArray(activityLog.action, ["agent.hire_created", "agent.created"]),
    eq(activityLog.actorType, "agent"), eq(activityLog.actorId, managerId),
  )).limit(1);
  return hires.length > 0;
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
  return hasHireRecord(db, target.companyId, actor.agentId, target.id);
}

/**
 * The same relationship, read inside the caller's transaction with the target
 * row share-locked: a re-point takes a conflicting lock on that row, so it
 * commits wholly before the caller's transition (which this then refuses) or after it.
 */
export async function holdsHiringManagerAuthority(tx: Db, companyId: string, managerId: string, targetId: string) {
  const [target] = await tx.select({ reportsTo: agents.reportsTo }).from(agents)
    .where(and(eq(agents.id, targetId), eq(agents.companyId, companyId))).for("share");
  return target?.reportsTo === managerId && hasHireRecord(tx, companyId, managerId, targetId);
}

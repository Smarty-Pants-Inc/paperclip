import { and, eq, inArray } from "drizzle-orm";
import { activityLog, type Db } from "@paperclipai/db";

/**
 * True when an agent actor hired the target agent and the target still reports
 * directly to it in the same company. The hire comes from the server-written
 * hire record (actor = the hiring agent), which agents cannot edit. An agent
 * with configure rights can change `reportsTo`, so that alone is not enough.
 */
export async function isHiringManagerOf(
  db: Db,
  actor: Express.Request["actor"],
  target: { id: string; companyId: string; reportsTo: string | null } | null | undefined,
) {
  if (actor.type !== "agent" || !actor.agentId || !target || actor.companyId !== target.companyId) return false;
  if (target.reportsTo !== actor.agentId || (actor.keyScope && actor.keyScope.kind !== "standard")) return false;
  const hires = await db.select({ id: activityLog.id }).from(activityLog).where(and(
    eq(activityLog.companyId, target.companyId), eq(activityLog.entityType, "agent"), eq(activityLog.entityId, target.id),
    inArray(activityLog.action, ["agent.hire_created", "agent.created"]),
    eq(activityLog.actorType, "agent"), eq(activityLog.actorId, actor.agentId),
  ));
  return hires.length > 0;
}

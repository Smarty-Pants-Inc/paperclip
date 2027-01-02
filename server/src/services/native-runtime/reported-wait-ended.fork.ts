import { agentConfigRevisions, agents, heartbeatRunEvents, heartbeatRuns, issueRelations, issues, workspaceOperations, type Db } from "@paperclipai/db";
import { and, asc, desc, eq, exists, gt, inArray, lt, ne, or, sql } from "drizzle-orm";
import { matchBlockerOwnerAgent } from "./blocker-owner.js";

/**
 * Fork: whether the accepted blocked report names a task that finished after the report, while the run was being saved.
 * It reads only what is stored anyway, and nothing of a refused report: only the accepted one is stored as an event.
 * In doubt the answer is no, and the block goes to a person as before.
 */
export async function reportedWaitEnded(
  db: Db, run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId">, issueId: string, owner: unknown,
): Promise<boolean> {
  const { kind, name } = (owner ?? {}) as { kind?: unknown; name?: unknown };
  if (kind !== "agent" || typeof name !== "string") return false;
  const [report] = await db.select({ at: heartbeatRunEvents.createdAt }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.id),
    eq(heartbeatRunEvents.eventType, "run.result.proposed"),
  )).orderBy(desc(heartbeatRunEvents.seq)).limit(1);
  if (!report) return false;
  // A finished task counts as open until its own workspace save is through (pendingFinalizeBlockerCondition).
  const savedSince = exists(db.select({ id: workspaceOperations.id }).from(workspaceOperations).where(and(
    eq(workspaceOperations.companyId, issues.companyId), eq(workspaceOperations.executionWorkspaceId, issues.executionWorkspaceId),
    eq(workspaceOperations.issueId, issues.id), eq(workspaceOperations.phase, "workspace_finalize"),
    eq(workspaceOperations.status, "succeeded"), gt(workspaceOperations.finishedAt, report.at),
  )));
  // An edit of the task's links writes all of them anew. So a link that is older than the report was there all the time,
  // and no other one was taken off since.
  const finished = await db.select({ identifier: issues.identifier, agentId: issues.assigneeAgentId }).from(issueRelations)
    .innerJoin(issues, and(eq(issues.companyId, issueRelations.companyId), eq(issues.id, issueRelations.issueId))).where(and(
      eq(issueRelations.companyId, run.companyId), eq(issueRelations.relatedIssueId, issueId), eq(issueRelations.type, "blocks"),
      lt(issueRelations.createdAt, report.at), eq(issues.status, "done"),
      or(gt(issues.completedAt, report.at), savedSince),
    ));
  if (finished.length === 0) return false;
  // The report means the names of its own time. The first later revision of an agent still holds that name.
  const finishedBy = finished.flatMap(task => task.agentId ?? []);
  const [current, renamed] = await Promise.all([
    db.select({ id: agents.id, name: agents.name }).from(agents).where(and(eq(agents.companyId, run.companyId),
      or(ne(agents.status, "terminated"), inArray(agents.id, finishedBy)))),
    db.selectDistinctOn([agentConfigRevisions.agentId], { id: agentConfigRevisions.agentId,
      name: sql<string | null>`${agentConfigRevisions.beforeConfig} ->> 'name'` }).from(agentConfigRevisions)
      .where(and(eq(agentConfigRevisions.companyId, run.companyId), gt(agentConfigRevisions.createdAt, report.at)))
      .orderBy(agentConfigRevisions.agentId, asc(agentConfigRevisions.createdAt)),
  ]);
  const nameThen = new Map(renamed.map(row => [row.id, row.name]));
  const named = matchBlockerOwnerAgent(current.map(row => ({ id: row.id, name: nameThen.get(row.id) ?? row.name })), name);
  if (named.agentId) return named.agentId !== run.agentId && finishedBy.includes(named.agentId);
  // Agents also describe the owner by the task itself: "the reader of ABC-12".
  const words = name.split(/[^\p{L}\p{N}-]+/u);
  return finished.some(task => task.identifier !== null && words.includes(task.identifier));
}

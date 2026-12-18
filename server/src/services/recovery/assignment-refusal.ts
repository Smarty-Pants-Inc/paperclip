import { and, desc, eq, inArray, isNull, ne, or, sql } from "drizzle-orm";
import { activityLog, agents, heartbeatRuns, issueRecoveryActions, issues, type Db } from "@paperclipai/db";
import { evaluateAgentInvokabilityFromDb } from "../agent-invokability.js";
import { describeAssignmentRefusal } from "../assignee-trust-boundary.js";
import { authorizationService } from "../authorization.js";
import { parseHeartbeatPolicy } from "../heartbeat/timer-policy.js";
import { boundRunIssueIdSql } from "../run-task-binding.js";
import { issueRecoveryActionService } from "../issue-recovery-actions.js";
import { REFUSED_ASSIGNMENT_POLICY } from "../project-access-denial.js";

type Task = Omit<typeof issues.$inferSelect, "description">;

/** A new assignment replaces the creator's authority, including when a person made it.
 * The run that made the assignment names the return task. The parent can be unrelated. */
async function assignmentMaker(db: Db, task: Task) {
  const { companyId } = task;
  const [assignment] = await db.select({ action: activityLog.action, actorType: activityLog.actorType, agentId: activityLog.agentId,
    runId: activityLog.runId, assignee: sql<string | null>`coalesce(${activityLog.details}#>>'{changes,assigneeAgentId,to}',
      ${activityLog.details}->>'assigneeAgentId')` }).from(activityLog).where(and(
    eq(activityLog.companyId, companyId), eq(activityLog.entityType, "issue"), eq(activityLog.entityId, task.id),
    or(eq(activityLog.action, "issue.created"),
      and(eq(activityLog.action, "issue.reassigned"), sql`${activityLog.details}->>'changed' is distinct from 'false'`),
      and(eq(activityLog.action, "issue.updated"), sql`(${activityLog.details} ? 'assigneeAgentId' or
        ${activityLog.details}->'changes' ? 'assigneeAgentId')`)),
  )).orderBy(desc(activityLog.createdAt), desc(activityLog.id)).limit(1);
  const fromCreation = !assignment || assignment.action === "issue.created";
  if (assignment && (assignment.actorType !== "agent" || assignment.assignee !== task.assigneeAgentId)) return null;
  const agentId = fromCreation ? task.createdByAgentId : assignment.agentId;
  const runId = fromCreation ? task.originRunId ?? assignment?.runId : assignment.runId;
  if (assignment && assignment.agentId !== agentId) return null;
  if (!agentId || !runId || agentId === task.assigneeAgentId) return null;
  const [origin] = await db.select({ task: issues, agent: agents }).from(heartbeatRuns)
    .innerJoin(issues, and(eq(issues.companyId, companyId), sql`${issues.id}::text = ${boundRunIssueIdSql()}`))
    .innerJoin(agents, and(eq(agents.companyId, companyId), eq(agents.id, agentId)))
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId), eq(heartbeatRuns.agentId, agentId),
      ne(issues.id, task.id), eq(issues.assigneeAgentId, agentId), isNull(issues.hiddenAt),
      inArray(issues.status, ["todo", "in_progress", "in_review", "blocked"])));
  if (!origin || !parseHeartbeatPolicy(origin.agent).wakeOnDemand || !(await evaluateAgentInvokabilityFromDb(db, origin.agent)).invokable) return null;
  const actor = { type: "agent" as const, companyId, agentId, onBehalfOfUserId: origin.task.responsibleUserId };
  const access = authorizationService(db);
  for (const issue of [origin.task, task]) {
    if (!(await access.decide({ actor, action: "issue:read", resource: { type: "issue", companyId, issueId: issue.id,
      projectId: issue.projectId, parentIssueId: issue.parentId, status: issue.status,
      assigneeAgentId: issue.assigneeAgentId, assigneeUserId: issue.assigneeUserId } })).allowed) return null;
  }
  return { actor, issueId: origin.task.id, agentId };
}

export async function refusedAssignmentRoute(db: Db, task: Task) {
  const maker = await assignmentMaker(db, task);
  const boundary = task.assigneeAgentId && await describeAssignmentRefusal(db, maker?.actor ?? null, task.companyId,
    task.assigneeAgentId, task, "shared_notice");
  const reason = boundary ? `${boundary.description}. This assignment is outside that boundary.`
    : "The assigned agent cannot access the task or its workspace project.";
  return { maker, nextAction: `${reason} The same assignment would be refused again. ` +
    "Reassign the task to an agent that may work there, or cancel it." };
}

/** The original assignment or the maker's ability to act can disappear before delivery. */
export async function recheckRefusedAssignment(db: Db, prior: typeof issueRecoveryActions.$inferSelect) {
  const { companyId, sourceIssueId, id } = prior;
  return db.transaction(async tx => {
    const [task] = await tx.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, sourceIssueId))).for("update");
    if (!task || ["cancelled", "done"].includes(task.status)) return false;
    const [current] = await tx.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId),
      eq(issueRecoveryActions.id, id), eq(issueRecoveryActions.sourceIssueId, sourceIssueId), eq(issueRecoveryActions.status, "active"),
      eq(issueRecoveryActions.cause, prior.cause), eq(issueRecoveryActions.ownerType, prior.ownerType),
      sql`${issueRecoveryActions.evidence}->>'routingPolicy' = ${REFUSED_ASSIGNMENT_POLICY}`)).for("update");
    if (!current) return false;
    const actions = issueRecoveryActionService(tx);
    if (task.assigneeAgentId !== current.returnOwnerAgentId) {
      await actions.resolveActiveForIssue({ companyId, sourceIssueId, actionId: id, status: "resolved", outcome: "restored",
        resolutionNote: "The refused assignment changed." });
      return true;
    }
    if (current.ownerType !== "agent") return false;
    const maker = await assignmentMaker(tx as unknown as Db, task);
    if (maker && maker.agentId === current.ownerAgentId && maker.issueId === current.evidence.makerIssueId) return false;
    await actions.upsertSourceScoped({ companyId, sourceIssueId, kind: "stranded_assigned_issue", cause: current.cause,
      ownerType: "board", previousOwnerAgentId: current.ownerAgentId, returnOwnerAgentId: current.returnOwnerAgentId,
      fingerprint: current.fingerprint, nextAction: current.nextAction, attemptCount: current.attemptCount,
      wakePolicy: { type: "board_escalation", reason: current.cause, preservesSourceAssignee: true } });
    return false;
  });
}

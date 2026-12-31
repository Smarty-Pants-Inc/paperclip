import { and, desc, eq, inArray, isNotNull, isNull, ne, or, sql } from "drizzle-orm";
import { activityLog, agents, heartbeatRuns, issueRecoveryActions, issues, type Db } from "@paperclipai/db";
import { evaluateAgentInvokabilityFromDb } from "../agent-invokability.js";
import { describeAssignmentRefusal } from "../assignee-trust-boundary.js";
import { taskWorkspaceProjectRequirements } from "../task-workspace-access.js";
import { isTaskWithinLowTrustBoundary } from "../low-trust-runtime-containment.js";
import { authorizationService } from "../authorization.js";
import { parseHeartbeatPolicy } from "../heartbeat/timer-policy.js";
import { boundRunIssueIdSql } from "../run-task-binding.js";
import { issueRecoveryActionService } from "../issue-recovery-actions.js";
import { REFUSED_ASSIGNMENT_POLICY } from "../project-access-denial.js";
import { savedFilesNotWhole, UNREADABLE_SAVE_AGENT_MS, UNREADABLE_SAVE_POLICY } from "../remote-workspace-missing-save-reason.fork.js";
import { RETRY_FROM_SAVED_WORK_NEXT_ACTION } from "./stranded-notice.js";

type Task = Omit<typeof issues.$inferSelect, "description">;

/** A new assignment replaces the creator's authority, including when a person made it.
 * The run that made the assignment names the return task. The parent can be unrelated. */
async function assignmentMaker(db: Db, task: Task, receivingRunId?: string) {
  const { companyId } = task;
  const history = and(eq(activityLog.companyId, companyId), eq(activityLog.entityType, "issue"), eq(activityLog.entityId, task.id));
  // PATCH logs submitted fields alongside the committed delta. Only a change
  // of ownership counts. JSONB <> distinguishes an explicit null (unassigned)
  // from a missing side of a legacy receipt, which proves no transition.
  const details = activityLog.details;
  const changedAssignee = sql`case when ${details} ? 'changes' then
      ${details}#>'{changes,assigneeAgentId,from}' <> ${details}#>'{changes,assigneeAgentId,to}'
    else coalesce(${details}#>'{_previous,assigneeAgentId}', ${details}->'previousAssigneeAgentId') <> ${details}->'assigneeAgentId'
    end`;
  const [assignment] = await db.select({ action: activityLog.action, actorType: activityLog.actorType, agentId: activityLog.agentId,
    runId: activityLog.runId, assignee: sql<string | null>`case when ${activityLog.action} = 'issue.updated' and ${details} ? 'changes'
      then ${details}#>>'{changes,assigneeAgentId,to}' else ${details}->>'assigneeAgentId' end` }).from(activityLog).where(and(
    history,
    or(inArray(activityLog.action, ["issue.created", "issue.assigned", "issue.unassigned", "issue.handed_off"]),
      // Checkout can claim an unassigned task or keep its assignee. A release
      // breaks the chain even if checkout later restores the same agent.
      and(eq(activityLog.action, "issue.released"), sql`coalesce(${activityLog.details}->>'status', '') not in ('done', 'cancelled')`),
      and(eq(activityLog.action, "issue.admin_force_release"), sql`${activityLog.details}->>'clearAssignee' = 'true'`),
      and(eq(activityLog.action, "issue.checked_out"), sql`${activityLog.details}->>'agentId' is distinct from ${task.assigneeAgentId}`),
      and(eq(activityLog.action, "issue.reassigned"), sql`${activityLog.details}->>'changed' is distinct from 'false'`),
      and(eq(activityLog.action, "issue.updated"), or(changedAssignee,
        // The system assigns an orphan from null, without a previous-value field.
        and(eq(activityLog.actorType, "system"), sql`${details}->>'source' = 'recovery.reconcile_unassigned_blocking_issue'`)))),
  )).orderBy(desc(activityLog.createdAt), desc(activityLog.id)).limit(1);
  // Without an earlier assignment receipt a checkout cannot prove continuity.
  if (!assignment && (await db.select({ id: activityLog.id }).from(activityLog)
    .where(and(history, eq(activityLog.action, "issue.checked_out"))).limit(1)).length) return null;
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
  // Before dispatch there is no receiving run. Its origin policy can already
  // rule out reading the refused task, even for an otherwise standard agent.
  if (!receivingRunId) {
    const trust = (await taskWorkspaceProjectRequirements(db, companyId, [origin.task.id])).get(origin.task.id)?.trust;
    if (!trust || trust.kind === "denied" || (trust.kind === "low_trust_review" &&
        !await isTaskWithinLowTrustBoundary(db, trust.boundary, task))) return null;
  }
  const actor = { type: "agent" as const, companyId, agentId, runId: receivingRunId, onBehalfOfUserId: origin.task.responsibleUserId,
    ...(receivingRunId ? {} : { linkThreadId: origin.task.id }) };
  const access = authorizationService(db);
  for (const issue of [origin.task, task]) {
    if (!(await access.decide({ actor, action: "issue:read", resource: { type: "issue", companyId, issueId: issue.id,
      projectId: issue.projectId, parentIssueId: issue.parentId, status: issue.status,
      assigneeAgentId: issue.assigneeAgentId, assigneeUserId: issue.assigneeUserId } })).allowed) return null;
  }
  return { actor, issueId: origin.task.id, agentId, runId };
}

export async function refusedAssignmentRoute(db: Db, task: Task, receivingRunId?: string) {
  const maker = await assignmentMaker(db, task, receivingRunId);
  const boundary = task.assigneeAgentId && await describeAssignmentRefusal(db, maker?.actor ?? null, task.companyId,
    task.assigneeAgentId, task, "shared_notice");
  if (!boundary) return null;
  const reason = `${boundary.description}. This assignment or its workspace is outside that boundary.`;
  return { maker, nextAction: `${reason} The same assignment would be refused again. ` +
    "Reassign the task to an agent that may work there, or cancel it." };
}

/** Fork: who hears first that a task's saved files can't be opened. It is the agent who gave the task away, on the task that he did it from. Without him, or once
 * the task has stopped for another reason than that, it is a person. */
export async function unreadableSaveRoute(db: Db, task: Task, failedRunId: unknown, receivingRunId?: string) {
  const [run] = typeof failedRunId === "string" ? await db.select({ agentId: heartbeatRuns.agentId, error: heartbeatRuns.error }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, task.companyId), eq(heartbeatRuns.id, failedRunId))) : [];
  const unreadable = savedFilesNotWhole(run?.error);
  return { maker: unreadable && run!.agentId === task.assigneeAgentId ? await assignmentMaker(db, task, receivingRunId) : null,
    nextAction: unreadable?.nextAction ?? RETRY_FROM_SAVED_WORK_NEXT_ACTION };
}

/** Fork: whether the task has gone on since its files couldn't be opened: its newest finished run ended well. */
async function goesOnAgain(db: Db, task: Task) {
  const [newest] = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, task.companyId),
    sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${task.id}`, isNotNull(heartbeatRuns.finishedAt))).orderBy(desc(heartbeatRuns.createdAt)).limit(1);
  return newest?.status === "succeeded";
}

/** The original assignment or the maker's ability to act can disappear before delivery. */
export async function recheckRefusedAssignment(db: Db,
  prior: Pick<typeof issueRecoveryActions.$inferSelect, "companyId" | "sourceIssueId" | "id" | "cause" | "ownerType">,
  delivery?: "exhausted" | { runId: string; agentId: string; originId: string }) {
  const { companyId, sourceIssueId, id } = prior;
  return db.transaction(async tx => {
    const [task] = await tx.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, sourceIssueId))).for("update");
    if (!task || ["cancelled", "done"].includes(task.status)) return false;
    const [current] = await tx.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId),
      eq(issueRecoveryActions.id, id), eq(issueRecoveryActions.sourceIssueId, sourceIssueId), eq(issueRecoveryActions.status, "active"),
      eq(issueRecoveryActions.cause, prior.cause), eq(issueRecoveryActions.ownerType, prior.ownerType),
      inArray(sql`${issueRecoveryActions.evidence}->>'routingPolicy'`, [REFUSED_ASSIGNMENT_POLICY, UNREADABLE_SAVE_POLICY]))).for("update");
    if (!current) return false;
    const unreadable = current.evidence.routingPolicy === UNREADABLE_SAVE_POLICY; // Fork
    const receiving = delivery === "exhausted" ? undefined : delivery;
    if (receiving && (current.ownerAgentId !== receiving.agentId || current.evidence.makerIssueId !== receiving.originId)) return false;
    const actions = issueRecoveryActionService(tx);
    const route = unreadable ? await goesOnAgain(tx as unknown as Db, task) ? null
        : await unreadableSaveRoute(tx as unknown as Db, task, current.evidence.latestRunId ?? current.evidence.runId, receiving?.runId)
      : task.assigneeAgentId === current.returnOwnerAgentId ? await refusedAssignmentRoute(tx as unknown as Db, task, receiving?.runId) : null;
    if (!route) {
      await actions.resolveActiveForIssue({ companyId, sourceIssueId, actionId: id, status: "resolved", outcome: "restored",
        resolutionNote: unreadable ? "The task has gone on since." : "The assignment changed or its boundary no longer refuses it." });
      return true;
    }
    if (current.ownerType !== "agent") return false;
    const late = unreadable && Date.now() - current.createdAt.getTime() >= UNREADABLE_SAVE_AGENT_MS;
    if (delivery !== "exhausted" && !late && route.maker && route.maker.agentId === current.ownerAgentId &&
        route.maker.issueId === current.evidence.makerIssueId && route.maker.runId === current.evidence.makerRunId) return false;
    await actions.upsertSourceScoped({ companyId, sourceIssueId, kind: "stranded_assigned_issue", cause: current.cause,
      ownerType: "board", previousOwnerAgentId: current.ownerAgentId, returnOwnerAgentId: current.returnOwnerAgentId,
      fingerprint: current.fingerprint, nextAction: route.nextAction, attemptCount: current.attemptCount,
      wakePolicy: { type: "board_escalation", reason: current.cause, preservesSourceAssignee: true } });
    return false;
  });
}

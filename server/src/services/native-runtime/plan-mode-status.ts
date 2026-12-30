import { and, desc, eq, gt, ne, sql } from "drizzle-orm";
import { activityLog, companyMemberships, documentRevisions, issueDocuments, issues, statusDecisions, type Db } from "@paperclipai/db";
import { buildIssueMonitorClearedPatch, normalizeIssueExecutionPolicy } from "../issue-execution-policy.js";
import type { NativeAuthoritativeIssueStatus, NativeStatusDecision } from "./status-arbiter.js";

export const PLAN_NOT_PRODUCED_REASON = "plan_mode_plan_not_produced";

/**
 * Plan mode waits only on a plan review. A Plan-mode run that yields a
 * response wait with no plan to review (none saved, or the current revision
 * already answered) must not rest as a silent wait. The agent is asked once to
 * save its plan (its review card then opens); after that, the task keeps its
 * status and shows a recovery step.
 */
export function planNotProducedDecision(input: {
  priorIssueStatus: NativeAuthoritativeIssueStatus;
  agentId: string;
  allowIncompleteContinuation?: boolean;
}): Omit<NativeStatusDecision, "policyVersion"> {
  if (input.allowIncompleteContinuation === false) {
    return {
      statusAction: "preserve", toStatus: input.priorIssueStatus,
      reasonCode: PLAN_NOT_PRODUCED_REASON, unblockDescriptor: null,
      effects: [{ kind: "record_finalization_error", cause: PLAN_NOT_PRODUCED_REASON,
        nextAction: "The agent finished in Plan mode without a new plan to review. Send it a message: ask for the plan, or remove Plan mode first and tell it to start the work.",
        agentId: input.agentId }],
    };
  }
  return {
    statusAction: "in_progress", toStatus: "in_progress",
    reasonCode: PLAN_NOT_PRODUCED_REASON, unblockDescriptor: null,
    effects: [{
      kind: "enqueue_continuation", continuationKind: "same_agent",
      summary: "This task is in Plan mode and there is no new plan to review. Save your plan (or the revised plan) to this task's Plan document; Paperclip then asks the user to approve it. If you need an answer first, ask a question instead of waiting.",
      // The bounded incomplete-report key: a second miss gets the recovery step.
      idempotencyKey: "native-completion-incomplete", agentId: input.agentId,
    }],
  };
}

/**
 * The agent was reminded once and saved no plan again: the person decides. They write to the agent, or switch the task out of
 * Plan mode. Until there is a newer run or another mode, no sweep of the server continues the task by itself.
 */
export function waitsForPersonsPlanChoice(issue: { workMode: string }, action: { cause: string; evidence: Record<string, unknown> | null } | null | undefined,
  latestRunId: string | null | undefined): boolean {
  return issue.workMode === "planning" && action?.cause === PLAN_NOT_PRODUCED_REASON && Boolean(latestRunId) && action.evidence?.runId === latestRunId;
}

/**
 * The error that leaves the run's own end open. A missing plan doesn't: the run is over, and what's left is the person's step.
 * An open end would show "Retry" and hold back the task's timer for as long as the person takes.
 */
export function errorThatKeepsRunOpen(effects: NativeStatusDecision["effects"]) {
  return effects.find(effect => effect.kind === "record_finalization_error" && effect.cause !== PLAN_NOT_PRODUCED_REASON) as
    Extract<NativeStatusDecision["effects"][number], { kind: "record_finalization_error" }> | undefined;
}

type TaskRef = { companyId: string; issueId: string };

/**
 * The person who asked for this plan: they set the task to Plan mode, or made the task. Null if only agents did.
 * Nobody else may find the missing plan in their Inbox. Agents make most tasks, and those would all end with one person.
 */
export async function personWhoAskedForPlan(db: Pick<Db, "select">, { companyId, issueId }: TaskRef): Promise<string | null> {
  // Only the last switch counts: a person's earlier one is over once an agent has asked for a plan after it.
  const [switched] = await db.select({ actor: activityLog.actorType, id: activityLog.actorId }).from(activityLog).where(and(
    eq(activityLog.companyId, companyId), eq(activityLog.entityType, "issue"), eq(activityLog.entityId, issueId),
    eq(activityLog.action, "issue.updated"), sql`${activityLog.details}->'_previous' ? 'workMode'`, sql`${activityLog.details}->>'workMode' = 'planning'`,
  )).orderBy(desc(activityLog.createdAt)).limit(1);
  const [task] = await db.select({ person: issues.createdByUserId, agent: issues.createdByAgentId }).from(issues)
    .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
  // Whoever made the task counts only if nobody has switched it since. An agent can ask for a plan on a person's task, too.
  const person = switched ? (switched.actor === "user" ? switched.id : null) : task?.agent ? null : task?.person;
  if (!person) return null;
  const [member] = await db.select({ id: companyMemberships.id }).from(companyMemberships).where(and(eq(companyMemberships.companyId, companyId),
    eq(companyMemberships.principalType, "user"), eq(companyMemberships.principalId, person), eq(companyMemberships.status, "active")));
  return member ? person : null;
}

/**
 * While a person has the step, the task's timer starts the agent once. Without a limit, an agent that sets a timer in every turn
 * would start itself again and again. So its next own timer is taken off, until a person has started it. A person's timer stays.
 * Returns the change to the task, or null.
 */
export async function takeOffSpentOwnTimer(db: Pick<Db, "select">, { companyId, issueId, decisionId }: TaskRef & { decisionId: string }) {
  const [task] = await db.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
  if (!task?.monitorNextCheckAt || task.monitorScheduledBy !== "assignee" || !task.monitorLastTriggeredAt) return null;
  const [stepBefore] = await db.select({ at: statusDecisions.createdAt }).from(statusDecisions).where(and(eq(statusDecisions.companyId, companyId),
    eq(statusDecisions.issueId, issueId), ne(statusDecisions.id, decisionId), eq(statusDecisions.reasonCode, PLAN_NOT_PRODUCED_REASON),
    sql`${statusDecisions.decisionJson}->'effects' @> '[{"kind":"record_finalization_error"}]'::jsonb`)).orderBy(desc(statusDecisions.createdAt)).limit(1);
  if (!stepBefore || task.monitorLastTriggeredAt <= stepBefore.at) return null;
  return { nextCheckAt: task.monitorNextCheckAt, identifier: task.identifier,
    patch: buildIssueMonitorClearedPatch({ issue: task, policy: normalizeIssueExecutionPolicy(task.executionPolicy), clearReason: "dispatch_skipped" }) };
}

/** Who finds a missing plan in their Inbox, as the step was saved. Null: it stands in the company's list. */
export function planAskedBy(step: { cause: string; evidence: Record<string, unknown> | null }): string | null {
  const person = step.cause === PLAN_NOT_PRODUCED_REASON ? step.evidence?.planAskedByUserId : null;
  return typeof person === "string" ? person : null;
}

/** The step about a missing plan is over once the task has left Plan mode or a plan was saved after it. */
export async function planNoLongerMissing(db: Pick<Db, "select">, { companyId, issueId, since }: TaskRef & { since: Date }): Promise<boolean> {
  const [task] = await db.select({ workMode: issues.workMode }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
  if (task && task.workMode !== "planning") return true;
  const [saved] = await db.select({ id: documentRevisions.id }).from(documentRevisions)
    .innerJoin(issueDocuments, eq(issueDocuments.documentId, documentRevisions.documentId))
    .where(and(eq(issueDocuments.companyId, companyId), eq(issueDocuments.issueId, issueId), eq(issueDocuments.key, "plan"),
      gt(documentRevisions.createdAt, since))).limit(1);
  return Boolean(saved);
}

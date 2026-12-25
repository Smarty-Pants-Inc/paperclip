import { and, eq, inArray, sql } from "drizzle-orm";
import { agentWakeupRequests, agents, heartbeatRuns, issueRecoveryActions, issues, issueThreadInteractions, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { logger } from "../middleware/logger.js";
import { activeIssueInteractionCondition, ordinaryQuestionCondition } from "./issue-question-context.js";

/**
 * Fork. A native run was cut off while its agent's own question to a person is open. The question is the wait, so the
 * person sees the question, and no blocker item and no Retry beside it. This is a view only: it changes no hold, no
 * status, no check's time and no run.
 *
 * The fresh-continuation fallback puts an OwnQuestionNote into its check mark when that question is the only thing in
 * its way. The mark can outlive its reason, so it only names a candidate: `ownQuestionOnlyRuns` reads every fact that can
 * change after the check again, at every read. A fact that fails or cannot be read ends the cover on that read.
 */
export type OwnQuestionNote = {
  ownQuestionOnly: true;
  /** The newest write among the task's blocking holds, as the check read them. The mark's `checkedAt` cannot stand in for
   * it: that is when the pass started, and a hold can be written between that moment and the read. */
  ownQuestionHoldsWrittenAt: number;
};
/** An overdue check ends the cover. The backlog pass clears its own pacing (5 tasks a pass, 10 in 60 seconds) in less. */
export const OWN_QUESTION_CHECK_GRACE_MS = 5 * 60_000;

type Task = { issueId: string; agentId: string };
type Mark = { kind?: unknown; reason?: unknown; checkedAt?: unknown; nextCheckAt?: unknown; observationOrder?: unknown } & { [key in keyof OwnQuestionNote]?: unknown };

/** A hold that stops new runs of its task: open, or settled without permission to replay (`blocksExecution`). */
export function blockingHoldSql() {
  return sql<boolean>`(${issueRecoveryActions.status} in ('active', 'escalated')
    or ${issueRecoveryActions.evidence}#>>'{automaticRecovery,replay}' = 'blocked')`;
}

/** When the newest of these holds was created or last written, in whole milliseconds. */
export function holdsWrittenAt(holds: ReadonlyArray<{ createdAt: Date; updatedAt: Date }>): number {
  return Math.max(...holds.flatMap(hold => [hold.createdAt.getTime(), hold.updatedAt.getTime()]));
}

/**
 * The task lock serializes observations, not pass starts. Take the next number in that same
 * transaction, across the task's holds, for negative answers too. Read JSON as JSON: a bad
 * number must never abort the worker's transaction. This is part of its existing mark read.
 */
export function lastObservationOrderSql() {
  return sql<unknown>`(select sibling.evidence#>'{freshContinuationCheck,observationOrder}'
    from ${issueRecoveryActions} sibling
    where sibling.company_id = issue_recovery_actions.company_id
      and sibling.source_issue_id = issue_recovery_actions.source_issue_id
    order by sibling.evidence#>'{freshContinuationCheck,observationOrder}' desc nulls last limit 1)`;
}

/** The newest check mark among the task's blocking holds says so, and none of those holds was written after that check read them. */
function newestCheckSaysOwnQuestion(holds: ReadonlyArray<{ mark: Mark | null; createdAt: Date; updatedAt: Date }>, now: number): boolean {
  const marks = holds.flatMap(hold => hold.mark === null ? [] : [hold.mark]);
  if (!marks.length || !marks.every(mark => Number.isSafeInteger(mark.checkedAt))) return false;
  // Older releases saved no order. If any mark is unordered we can only trust unanimous
  // evidence; otherwise every mark tied for last must agree. Never rank by pass start.
  let newest: number | null = 0;
  for (const { observationOrder } of marks) {
    if (observationOrder === undefined) newest = null;
    else if (typeof observationOrder !== "number" || !Number.isSafeInteger(observationOrder) || observationOrder < 1) return false;
    else if (newest !== null) newest = Math.max(newest, observationOrder);
  }
  const writtenAt = holdsWrittenAt(holds);
  return marks.every(mark => (newest !== null && mark.observationOrder !== newest) || (mark.ownQuestionOnly === true && mark.kind === "person_owned"
    && mark.reason === "question_pending" && typeof mark.nextCheckAt === "number" && now <= mark.nextCheckAt + OWN_QUESTION_CHECK_GRACE_MS
    && typeof mark.ownQuestionHoldsWrittenAt === "number" && writtenAt <= mark.ownQuestionHoldsWrittenAt));
}

/** The candidate: a settled hold whose last check found only the agent's own question, and whose next check is not overdue. */
export function ownQuestionHoldSql(now = Date.now()) {
  const { status, outcome, evidence } = issueRecoveryActions;
  return sql<boolean>`(${status} = 'resolved' and ${outcome} = 'blocked' and ${evidence}#>>'{automaticRecovery,replay}' = 'blocked'
    and ${evidence}#>'{freshContinuationCheck,ownQuestionOnly}' = 'true'::jsonb
    and ${evidence}#>'{freshContinuationCheck,nextCheckAt}' >= to_jsonb(${now - OWN_QUESTION_CHECK_GRACE_MS}::bigint))`;
}

/**
 * The tasks with an active card where every active card is their agent's own ordinary question to a person, which wakes
 * that agent when it is answered. One card of another kind, policy, maker or addressee leaves the task out.
 */
export async function tasksWithOnlyOwnQuestions(db: Db, companyId: string, tasks: readonly Task[]): Promise<Set<string>> {
  if (!tasks.length) return new Set();
  const card = issueThreadInteractions;
  const rows = await db.select({ issueId: card.issueId, agentId: card.createdByAgentId,
    own: sql<boolean>`bool_and(${ordinaryQuestionCondition()} and ${card.continuationPolicy} = 'wake_assignee'
      and ${card.createdByUserId} is null and ${card.addresseeAgentId} is null)` })
    .from(card).where(and(eq(card.companyId, companyId), inArray(card.issueId, tasks.map(task => task.issueId)),
      eq(card.status, "pending"), activeIssueInteractionCondition()))
    .groupBy(card.issueId, card.createdByAgentId);
  return new Set(tasks.filter(task => {
    const makers = rows.filter(row => row.issueId === task.issueId);
    return makers.length === 1 && makers[0]!.agentId === task.agentId && makers[0]!.own === true;
  }).map(task => task.issueId));
}

/** The tasks for which some wake of a person is saved and not delivered, whatever it carries. */
export async function tasksWithSavedPersonWake(db: Db, companyId: string, issueIds: readonly string[]): Promise<Set<string>> {
  if (!issueIds.length) return new Set();
  const issueId = sql<string>`${agentWakeupRequests.payload}->>'issueId'`;
  const rows = await db.selectDistinct({ issueId }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
    eq(agentWakeupRequests.requestedByActorType, "user"), inArray(issueId, [...issueIds])));
  return new Set(rows.map(row => row.issueId));
}

/**
 * The tasks whose blocker item and Retry the view leaves out now, each with the cut-off run that its holds name. The
 * Inbox's blocker read and the interruption presentation both ask here; each read is its own snapshot.
 */
export async function ownQuestionOnlyRuns(db: Db, companyId: string, issueIds: readonly string[], now = Date.now()): Promise<Map<string, string>> {
  try {
    return await readOwnQuestionOnlyRuns(db, companyId, [...new Set(issueIds)], now);
  } catch (error) {
    logger.warn({ err: error, companyId }, "Could not read whether only the agent's own question is open; the blocker item and Retry stay");
    return new Map();
  }
}

async function readOwnQuestionOnlyRuns(db: Db, companyId: string, issueIds: string[], now: number) {
  const covered = new Map<string, string>();
  if (!issueIds.length) return covered;
  const { evidence } = issueRecoveryActions;
  const [tasks, holds] = await Promise.all([
    db.select({ id: issues.id, status: issues.status, statusVersion: issues.statusVersion, lastStatusDecisionId: issues.lastStatusDecisionId,
      blockedTransitionAt: issues.blockedTransitionAt, assigneeAgentId: issues.assigneeAgentId, assigneeUserId: issues.assigneeUserId,
      projectId: issues.projectId }).from(issues).where(and(eq(issues.companyId, companyId), inArray(issues.id, issueIds))),
    db.select({ issueId: issueRecoveryActions.sourceIssueId, createdAt: issueRecoveryActions.createdAt, updatedAt: issueRecoveryActions.updatedAt,
      runId: sql<string | null>`${evidence}->>'runId'`, mark: sql<Mark | null>`${evidence}->'freshContinuationCheck'`,
      nativeFailureBlock: sql<unknown>`${evidence}->'nativeFailureBlock'`,
      workspaceFinalizationBlock: sql<unknown>`${evidence}->'workspaceFinalizationBlock'` })
      .from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId),
        inArray(issueRecoveryActions.sourceIssueId, issueIds), blockingHoldSql())),
  ]);
  // These services import the issue reader, which imports this module.
  const { holdOwnsBlockedStatus } = await import("./recovery-hold-blocked-status.js");
  const candidates = tasks.flatMap(task => {
    if (task.status !== "blocked" || !task.assigneeAgentId || task.assigneeUserId) return [];
    const own = holds.filter(hold => hold.issueId === task.id);
    const runId = own[0]?.runId;
    if (!runId || !isUuidLike(runId) || !own.every(hold => hold.runId === runId) || !newestCheckSaysOwnQuestion(own, now)) return [];
    // Only a receipt that names this run and this version of the block. The time heuristic for holds without one is not enough.
    const receipt = own.some(hold => (hold.nativeFailureBlock !== null || hold.workspaceFinalizationBlock !== null)
      && holdOwnsBlockedStatus({ createdAt: hold.createdAt, evidence: {
        ...(hold.nativeFailureBlock !== null ? { nativeFailureBlock: hold.nativeFailureBlock } : {}),
        ...(hold.workspaceFinalizationBlock !== null ? { workspaceFinalizationBlock: hold.workspaceFinalizationBlock } : {}) } },
      task, { id: runId, finishedAt: null }));
    return receipt ? [{ issueId: task.id, agentId: task.assigneeAgentId, projectId: task.projectId, runId }] : [];
  });
  if (!candidates.length) return covered;
  const ids = candidates.map(task => task.issueId);
  const projectIds = [...new Set(candidates.flatMap(task => task.projectId ? [task.projectId] : []))];
  const [{ loadActiveInterruptionContextAndGates }, { issueTreeControlService }, { issueService }] = await Promise.all([
    import("./task-interruption-context-loader.js"), import("./issue-tree-control.js"), import("./issues.js")]);
  const [runs, gates, questions, savedWakes, readiness] = await Promise.all([
    db.select({ id: heartbeatRuns.id, agentId: heartbeatRuns.agentId, agentStatus: agents.status, lifecycleState: agents.lifecycleState })
      .from(heartbeatRuns).innerJoin(agents, and(eq(agents.companyId, heartbeatRuns.companyId), eq(agents.id, heartbeatRuns.agentId)))
      .where(and(eq(heartbeatRuns.companyId, companyId), inArray(heartbeatRuns.id, candidates.map(task => task.runId)))),
    loadActiveInterruptionContextAndGates(db, companyId, { activeIds: ids, agentIds: [], projectIds }),
    tasksWithOnlyOwnQuestions(db, companyId, candidates),
    tasksWithSavedPersonWake(db, companyId, ids),
    issueService(db).listDependencyReadiness(companyId, ids, db),
  ]);
  if (gates.company?.status !== "active") return covered;
  // A pause on any parent holds the task too, though the task is no member of that hold.
  const pauses = gates.anyActivePauseHold
    ? await issueTreeControlService(db).listActivePauseHoldGates(companyId, ids, { anyActivePauseHold: true }) : new Map();
  for (const task of candidates) {
    const run = runs.find(row => row.id === task.runId);
    const project = task.projectId ? gates.projectRows.find(row => row.id === task.projectId) : null;
    // The agent's availability as the fallback reads it (personOwnedTaskWait).
    if (!run || run.agentId !== task.agentId || run.lifecycleState !== "ready"
      || ["paused", "terminated", "pending_approval"].includes(run.agentStatus)) continue;
    if (project === undefined || project?.pausedAt || gates.pausedIssueIds.includes(task.issueId) || pauses.has(task.issueId)) continue;
    if (gates.approvalIssueIds.includes(task.issueId) || !questions.has(task.issueId) || savedWakes.has(task.issueId)) continue;
    if (readiness.get(task.issueId)?.isDependencyReady !== true) continue;
    covered.set(task.issueId, task.runId);
  }
  return covered;
}

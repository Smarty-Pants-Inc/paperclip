import { and, eq, inArray, isNotNull, isNull, sql } from "drizzle-orm";
import { heartbeatRuns, issueRecoveryActions, issueThreadInteractions, issues, statusDecisions, type Db } from "@paperclipai/db";
import { queuedInteractionId } from "./queued-interaction-response.js";
import { ordinaryQuestionCondition } from "./issue-question-context.js";
import { issueRecoveryActionService } from "./issue-recovery-actions.js";
import { NATIVE_AGENT_BLOCKER_HANDOFF_CODE } from "./native-runtime/native-agent-blocker.js";
import { NATIVE_ENVIRONMENT_BLOCKER_EXHAUSTED_CODE } from "./native-runtime/native-environment-blocker.js";
import { NATIVE_PROVIDER_CRASH_HOLD_CAUSE } from "./native-runtime/native-terminal-hold.js";
import { refusedTaskAwaitsPerson } from "./refused-task-hold.fork.js";

const BOARD_BOUND_BLOCKER_REASON_CODES = [NATIVE_AGENT_BLOCKER_HANDOFF_CODE, NATIVE_ENVIRONMENT_BLOCKER_EXHAUSTED_CODE];
const AGENT_REPORTED_BLOCKER_REASON_CODES = ["current_track_blocker_waiting", "task_wide_blocker_bound", ...BOARD_BOUND_BLOCKER_REASON_CODES];
const PERSON_RESOLVED_BLOCKER_OWNER_KINDS = ["user", "board", "external", "unspecified"];

export type AgentBlockingQuestionState = { lastStatusDecisionId: string | null; statusVersion: number };

export async function questionsAwaitedByAgentBlock(db: Pick<Db, "select">, input: {
  companyId: string; issueId: string; agentId: string | null | undefined; reasonCode: string | null;
  toStatus: string; unblockOwner: unknown; blockerOwnerKind?: string;
}): Promise<string[]> {
  const personResolves = input.blockerOwnerKind === undefined || BOARD_BOUND_BLOCKER_REASON_CODES.includes(input.reasonCode ?? "")
    ? input.unblockOwner === "board"
    : PERSON_RESOLVED_BLOCKER_OWNER_KINDS.includes(input.blockerOwnerKind);
  if (!input.agentId || input.toStatus !== "blocked" || !personResolves
    || !AGENT_REPORTED_BLOCKER_REASON_CODES.includes(input.reasonCode ?? "")) return [];
  const rows = await db.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions).where(and(
    eq(issueThreadInteractions.companyId, input.companyId),
    eq(issueThreadInteractions.issueId, input.issueId),
    eq(issueThreadInteractions.createdByAgentId, input.agentId),
    eq(issueThreadInteractions.status, "pending"),
    isNull(issueThreadInteractions.dismissedAt),
    ordinaryQuestionCondition(),
  ));
  return rows.map((row) => row.id).sort();
}

export async function agentBlockingQuestionState(db: Pick<Db, "select">, input: {
  companyId: string; issueId: string; agentId: string; context: unknown;
}): Promise<AgentBlockingQuestionState | null> {
  const interactionId = queuedInteractionId(input.context);
  if (!interactionId) return personAnswerContinues(db, input);
  const interactionStatus = (input.context as Record<string, unknown>).interactionStatus;
  const [row] = await db
    .select({ lastStatusDecisionId: statusDecisions.id, statusVersion: issues.statusVersion })
    .from(issueThreadInteractions)
    .innerJoin(issues, and(
      eq(issues.id, issueThreadInteractions.issueId),
      eq(issues.companyId, issueThreadInteractions.companyId),
    ))
    .innerJoin(statusDecisions, and(
      eq(statusDecisions.id, issues.lastStatusDecisionId),
      eq(statusDecisions.companyId, issues.companyId),
      eq(statusDecisions.issueId, issues.id),
    ))
    .innerJoin(heartbeatRuns, and(
      eq(heartbeatRuns.id, statusDecisions.runId),
      eq(heartbeatRuns.companyId, statusDecisions.companyId),
    ))
    .where(and(
      eq(issueThreadInteractions.id, interactionId),
      eq(issueThreadInteractions.companyId, input.companyId),
      eq(issueThreadInteractions.issueId, input.issueId),
      eq(issueThreadInteractions.createdByAgentId, input.agentId),
      eq(issueThreadInteractions.status, String(interactionStatus)),
      isNotNull(issueThreadInteractions.resolvedByUserId),
      isNotNull(issueThreadInteractions.resolvedAt),
      eq(issues.status, "blocked"),
      eq(issues.assigneeAgentId, input.agentId),
      eq(statusDecisions.applicationState, "applied"),
      eq(statusDecisions.toStatus, "blocked"),
      inArray(statusDecisions.reasonCode, AGENT_REPORTED_BLOCKER_REASON_CODES),
      sql`coalesce(${statusDecisions.decisionJson}->'awaitingInteractionIds', '[]'::jsonb) ? ${interactionId}`,
      sql`${statusDecisions.decisionJson}->>'projectedStatusVersion' = ${issues.statusVersion}::text`,
      eq(heartbeatRuns.agentId, input.agentId),
    ))
    .limit(1);
  return row ? { lastStatusDecisionId: row.lastStatusDecisionId, statusVersion: Number(row.statusVersion) } : personAnswerContinues(db, input);
}

/** Fork: whether the system itself blocked the task, when it gave up resuming a conversation whose provider had ended, and
 * nobody has decided anything since. The hold names the status version it set. */
async function crashHandoffBlocks(db: Pick<Db, "select">, task: Pick<typeof issues.$inferSelect,
  "id" | "companyId" | "status" | "assigneeAgentId" | "conversationAgentId" | "statusVersion">): Promise<boolean> {
  if (task.status !== "blocked" || task.conversationAgentId || !task.assigneeAgentId) return false;
  const [hold] = await db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, task.companyId), eq(issueRecoveryActions.sourceIssueId, task.id),
    eq(issueRecoveryActions.kind, "active_run_watchdog"), eq(issueRecoveryActions.cause, NATIVE_PROVIDER_CRASH_HOLD_CAUSE),
    eq(issueRecoveryActions.status, "active"), eq(issueRecoveryActions.ownerType, "board"),
    eq(issueRecoveryActions.returnOwnerAgentId, task.assigneeAgentId),
    // Only a first crash with a saved conversation has these: the system held it, and handed it over later.
    sql`${issueRecoveryActions.evidence} ? 'crashSession'`,
    sql`${issueRecoveryActions.evidence}#>>'{nativeFailureBlock,runId}' = ${issueRecoveryActions.evidence}->>'runId'`,
    sql`${issueRecoveryActions.evidence}#>>'{nativeFailureBlock,statusVersion}' = ${String(task.statusVersion)}`,
    // A task it waits for can be added without a new status version.
    sql`not exists (select 1 from issue_relations relation join issues blocker on blocker.id = relation.issue_id
      where relation.company_id = ${task.companyId} and relation.related_issue_id = ${task.id} and relation.type = 'blocks'
        and blocker.status not in ('done', 'cancelled'))`,
  )).limit(1);
  return Boolean(hold);
}

/** Fork: the answer's start has taken the task out of that block, so the hold has nothing left to ask a person. As after a
 * message: an active one would stay on their list, and nothing the system starts on this task would come through. */
export async function endAnsweredCrashHandoff(db: Db, input: { companyId: string; issueId: string; statusVersion: number }): Promise<void> {
  const [hold] = await db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.sourceIssueId, input.issueId),
    eq(issueRecoveryActions.kind, "active_run_watchdog"), eq(issueRecoveryActions.cause, NATIVE_PROVIDER_CRASH_HOLD_CAUSE),
    eq(issueRecoveryActions.status, "active"), eq(issueRecoveryActions.ownerType, "board"),
    sql`${issueRecoveryActions.evidence}#>>'{nativeFailureBlock,statusVersion}' = ${String(input.statusVersion)}`,
  )).limit(1);
  if (hold) await issueRecoveryActionService(db).resolveActiveForIssue({ companyId: input.companyId, sourceIssueId: input.issueId, actionId: hold.id,
    status: "cancelled", outcome: "cancelled", resolutionNote: "A person's answer continued the task." });
}

/** Fork: any answer from a person continues a task the provider refused, or one the system blocked after its provider had
 * ended, whether or not the task was waiting for it. */
async function personAnswerContinues(db: Pick<Db, "select">, input: Parameters<typeof agentBlockingQuestionState>[1]):
  Promise<AgentBlockingQuestionState | null> {
  const context = input.context as Record<string, unknown> | null;
  // An answer given in a connected chat counts too.
  const interactionId = queuedInteractionId({ ...context, externalChatContinuation: false });
  if (!interactionId) return null;
  const [task] = await db
    .select({ id: issues.id, companyId: issues.companyId, status: issues.status, assigneeAgentId: issues.assigneeAgentId,
      conversationAgentId: issues.conversationAgentId, lastStatusDecisionId: issues.lastStatusDecisionId, statusVersion: issues.statusVersion })
    .from(issueThreadInteractions)
    .innerJoin(issues, and(
      eq(issues.id, issueThreadInteractions.issueId),
      eq(issues.companyId, issueThreadInteractions.companyId),
    ))
    .where(and(
      eq(issueThreadInteractions.id, interactionId),
      eq(issueThreadInteractions.companyId, input.companyId),
      eq(issueThreadInteractions.issueId, input.issueId),
      eq(issueThreadInteractions.status, String(context?.interactionStatus)),
      isNotNull(issueThreadInteractions.resolvedByUserId),
      isNotNull(issueThreadInteractions.resolvedAt),
      eq(issues.assigneeAgentId, input.agentId),
    ))
    .limit(1);
  return task && (await refusedTaskAwaitsPerson(db, task) || await crashHandoffBlocks(db, task))
    ? { lastStatusDecisionId: task.lastStatusDecisionId, statusVersion: Number(task.statusVersion) } : null;
}

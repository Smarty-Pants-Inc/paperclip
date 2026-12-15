import { and, eq, inArray, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, issueRecoveryActions, issues, type Db } from "@paperclipai/db";
import { parseIssueExecutionState } from "../issue-execution-policy.js";

/** The wake Send for review queues for a stage whose low-trust reviewer needed a boundary. */
export const REVIEW_STAGE_RESTORE_KEY_PREFIX = "review-stage-restored:";

type Tx = Pick<Db, "select">;
type Run = typeof heartbeatRuns.$inferSelect;

/**
 * Admission of a Send for review wake, under the issue lock that serializes
 * every admission for the task. A live wake for the same action answers a
 * repeat: its run while that run is still queued or running, or the wake
 * itself while it waits behind the reviewer's current turn. A wake whose run
 * already ended answers nothing. Otherwise the action must still be open, and
 * its stage, reviewer and refused run must still be the ones the person
 * answered; anything else is skipped and the route keeps or replays the action.
 * Null lets ordinary admission queue the wake.
 */
export async function admitReviewStageRestore(tx: Tx, input: {
  issue: Pick<typeof issues.$inferSelect, "id" | "companyId" | "status">;
  agentId: string;
  idempotencyKey: string;
  payload: Record<string, unknown> | null | undefined;
}): Promise<{ kind: "replayed"; run: Run } | { kind: "deferred" } | { kind: "skipped" } | null> {
  const { issue, agentId, idempotencyKey } = input;
  const actionId = idempotencyKey.slice(REVIEW_STAGE_RESTORE_KEY_PREFIX.length);
  const payload = input.payload ?? {};
  const stage = (payload.executionStage ?? {}) as { stageId?: unknown };
  if (payload.recoveryActionId !== actionId || payload.issueId !== issue.id) return { kind: "skipped" };

  const wakes = await tx.select({ status: agentWakeupRequests.status, payload: agentWakeupRequests.payload, run: heartbeatRuns })
    .from(agentWakeupRequests)
    .leftJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, agentWakeupRequests.companyId), eq(heartbeatRuns.id, agentWakeupRequests.runId)))
    .where(and(eq(agentWakeupRequests.companyId, issue.companyId), eq(agentWakeupRequests.agentId, agentId),
      eq(agentWakeupRequests.idempotencyKey, idempotencyKey),
      inArray(agentWakeupRequests.status, ["queued", "claimed", "deferred_issue_execution"])));
  for (const wake of wakes) {
    if (wake.run && ["queued", "running"].includes(wake.run.status)
      && wake.run.contextSnapshot?.recoveryActionId === actionId) return { kind: "replayed", run: wake.run };
    if (!wake.run && wake.status === "deferred_issue_execution" && !wake.payload?.executionWait) return { kind: "deferred" };
  }

  const [action] = await tx.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, issue.companyId),
    eq(issueRecoveryActions.sourceIssueId, issue.id), eq(issueRecoveryActions.id, actionId)));
  // The caller holds the task's row lock, so this read is the state it admits against.
  const [row] = await tx.select({ executionState: issues.executionState }).from(issues)
    .where(and(eq(issues.companyId, issue.companyId), eq(issues.id, issue.id)));
  const state = parseIssueExecutionState(row?.executionState);
  const current = action?.status === "active" && action.cause === "execution_review_participant_recovery"
    && action.previousOwnerAgentId === agentId && action.evidence.latestRunId === payload.refusedRunId
    && issue.status === "in_review" && state?.status === "pending" && !!state.currentStageId
    && state.currentStageId === stage.stageId && action.fingerprint.endsWith(`:missing_low_trust_boundary:${state.currentStageId}`)
    && state.currentParticipant?.type === "agent" && state.currentParticipant.agentId === agentId;
  return current ? null : { kind: "skipped" };
}

/** Whether a Send for review wake is waiting behind the reviewer's current turn. */
export async function hasDeferredReviewStageRestore(db: Tx, companyId: string, idempotencyKey: string) {
  const [row] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.idempotencyKey, idempotencyKey),
    eq(agentWakeupRequests.status, "deferred_issue_execution"), sql`${agentWakeupRequests.payload} -> 'executionWait' is null`,
    sql`${agentWakeupRequests.runId} is null`)).limit(1);
  return Boolean(row);
}

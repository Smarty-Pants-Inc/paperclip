import { and, eq, gte, isNull, or, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, personStopReceipts, type Db, type issues } from "@paperclipai/db";
import { parseObject } from "../adapters/utils.js";
import { boundRunIssueIdSql } from "./run-task-binding.js";
import type { SavedDecision } from "./saved-receipt-authority.js";

type Task = Pick<typeof issues.$inferSelect, "id" | "companyId" | "status" | "statusVersion" | "lastStatusDecisionId">;

/** There is no queued primary yet. A Stop on the source or an intervening
 * attempt (even a resource wait) wins before we record or admit a turn. */
export async function replayStopped(tx: Db, task: Task, agentId: string, sourceRunId: string | null, since: Date) {
  const attempts = await tx.select({ run: heartbeatRuns, receipt: personStopReceipts.runId }).from(heartbeatRuns)
    .leftJoin(personStopReceipts, eq(personStopReceipts.runId, heartbeatRuns.id)).where(and(
      eq(heartbeatRuns.companyId, task.companyId), eq(boundRunIssueIdSql(), task.id), eq(heartbeatRuns.agentId, agentId),
      or(sourceRunId ? eq(heartbeatRuns.id, sourceRunId) : undefined, gte(heartbeatRuns.finishedAt, since), isNull(heartbeatRuns.finishedAt))));
  const { hasRequestedStopMark } = await import("./explicit-native-continuation.js");
  return attempts.some(({ run, receipt }) => receipt || hasRequestedStopMark(run));
}

export function replayTurn(task: Task) {
  // The same transaction restores a failure-owned block to todo. The
  // status trigger advances the version on that transition only.
  const restoring = task.status === "blocked";
  return { status: restoring ? "todo" : task.status,
    statusVersion: task.statusVersion + (restoring ? 1 : 0), lastStatusDecisionId: task.lastStatusDecisionId };
}

/** Under the task lock, retain the original decision until the fresh wake has
 * its own id. A board restoration is a new grant, never a replay of a Stop. */
export async function replayAdmission(tx: Db, task: Task, agentId: string, sourceRunId: string, evidence: Record<string, unknown>) {
  const prior = parseObject(evidence.replayTurn);
  const operator = Boolean(evidence.replayDisposition);
  if (!operator && !evidence.replayTurn) return null;
  const recordedAt = parseObject(evidence.executionReconciliation).recordedAt;
  if (typeof recordedAt !== "string" || !["todo", "in_progress"].includes(task.status)
    || (!operator && (prior.status !== task.status || prior.statusVersion !== task.statusVersion
      || prior.lastStatusDecisionId !== task.lastStatusDecisionId))
    || await replayStopped(tx, task, agentId, operator ? null : sourceRunId, new Date(recordedAt))) return false;
  // Use the saved-comment checkout policy: this is neither the answer to a
  // question nor authority to reopen a dependency block. The system receipt
  // is not a user's message and must never be rearmed as one on cancellation.
  return { ...replayTurn(task), sourceRunId, kind: "comment", wait: { reason: "replay_continuation" } } satisfies Omit<SavedDecision, "wakeId">;
}

/** A newer decision can win after admission but before the provider handoff.
 * Return only the passive inputs of the cancelled turn, never its authority. */
export async function returnReplayInputs(tx: Db, run: typeof heartbeatRuns.$inferSelect, issueId: string, now: Date) {
  const actionId = run.contextSnapshot?.recoveryActionId;
  if (typeof actionId !== "string" || run.resultJson?.firstTurnDispatchCommitted || parseObject(run.usageJson?.budgetDispatch).handedOffAt) return null;
  await tx.update(agentWakeupRequests).set({ status: "deferred_issue_execution", runId: null, claimedAt: null, finishedAt: null,
    updatedAt: now, payload: sql`jsonb_set(${agentWakeupRequests.payload}, '{replayInputOnlyAt}', to_jsonb(${now.getTime()}::bigint))`,
  }).where(and(eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
    eq(agentWakeupRequests.runId, run.id), eq(agentWakeupRequests.status, "coalesced"),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
    sql`${agentWakeupRequests.payload}#>>'{executionWait,recoveryActionId}' = ${actionId}`,
    sql`${agentWakeupRequests.payload}->'preDispatchInputOnly' = 'true'::jsonb and ${agentWakeupRequests.payload} ? 'replayInputOnlyAt'`));
  return null;
}

/** The exact hold's inputs may ride an admitted turn but never start one.
 * Fence at the decision, before a repair or a later invalidation can open
 * either the ordinary release drain or the settled-hold resumer. */
export async function parkReplayInputs(tx: Db, input: {
  companyId: string; issueId: string; agentId: string; actionId: string;
}, now: Date) {
  await tx.update(agentWakeupRequests).set({ updatedAt: now,
    payload: sql`${agentWakeupRequests.payload} || ${JSON.stringify({ preDispatchInputOnly: true, replayInputOnlyAt: now.getTime() })}::jsonb` })
    .where(and(eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.agentId, input.agentId),
      eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`,
      sql`${agentWakeupRequests.payload}#>>'{executionWait,recoveryActionId}' = ${input.actionId}`,
      sql`${agentWakeupRequests.payload}#>>'{executionWait,reason}' = 'execution_recovery'`,
      sql`not (${agentWakeupRequests.payload} ? 'preDispatchInputOnly')`,
      or(and(eq(agentWakeupRequests.reason, "issue_commented"), eq(agentWakeupRequests.requestedByActorType, "agent")),
        and(eq(agentWakeupRequests.reason, "issue_blockers_resolved"), eq(agentWakeupRequests.requestedByActorType, "system"),
          sql`${agentWakeupRequests.requestedByActorId} = 'native-status-wake-dispatch:' || (${agentWakeupRequests.payload}#>>'{_paperclipWakeContext,nativeStatusWakeIntentId}')`))));
}

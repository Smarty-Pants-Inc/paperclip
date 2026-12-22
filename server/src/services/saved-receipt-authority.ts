import { and, eq, gte, inArray, isNull, or, sql } from "drizzle-orm";
import { alias } from "drizzle-orm/pg-core";
import { agentWakeupRequests, heartbeatRuns, issueRecoveryActions, issues, type Db } from "@paperclipai/db";
import { parseObject } from "../adapters/utils.js";
import { agentBlockingQuestionState } from "./blocked-question-answer.js";
import { canonicalExecutionUuid } from "./execution-identity.js";
import { dependencyCheckoutVersion, settledDependencyDecision } from "./issue-dependency-wakeups.js";
import { hasCurrentDependencyBlock } from "./last-blocker-removal.fork.js";
import { personStopOutcome } from "./person-stop-result.js";
import { recordedUserStop, userStopBoundaryAt } from "./run-cancellation.js";
import { boundRunIssueIdSql } from "./run-task-binding.js";
import { piCutDecisionPending } from "./native-runtime/native-terminal-hold.js";

type Wake = typeof agentWakeupRequests.$inferSelect;
type Run = Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId" | "contextSnapshot" | "wakeupRequestId">;
type Task = Pick<typeof issues.$inferSelect, "id" | "companyId" | "status" | "statusVersion" | "lastStatusDecisionId" |
  "assigneeAgentId" | "executionRunId" | "checkoutRunId">;
export type SavedDecision = Pick<Task, "status" | "statusVersion" | "lastStatusDecisionId"> & {
  wakeId: string; sourceRunId: string | null; kind: "answer" | "comment" | "dependency" | "continuation";
  recoveryActionId?: string | null;
  wait?: Record<string, unknown>;
  originalReason?: string | null;
  explicitRetryRunId?: string;
  explicitRetryAt?: string;
};

/** A copied context on a different request is not authority to release this one. */
export function savedDecision(run: Pick<Run, "contextSnapshot" | "wakeupRequestId">): SavedDecision | null {
  const person = run.contextSnapshot?.savedPersonDecision as SavedDecision | undefined;
  if (person && run.wakeupRequestId && person.wakeId === run.wakeupRequestId) return person;
  const dependency = settledDependencyDecision(run);
  if (dependency) return { ...dependency, kind: "dependency" };
  const continuation = run.contextSnapshot?.freshContinuationDecision as Partial<SavedDecision> | undefined;
  if (continuation && continuation.kind === "continuation" && run.wakeupRequestId
      && (continuation.wakeId == null || continuation.wakeId === run.wakeupRequestId)
      && typeof continuation.sourceRunId === "string"
      && typeof continuation.status === "string"
      && typeof continuation.statusVersion === "number") {
    return { ...continuation, kind: "continuation", wakeId: run.wakeupRequestId } as SavedDecision;
  }
  return null;
}

export async function heldPersonDecision(tx: Db, task: Task, wake: Wake): Promise<SavedDecision | null> {
  const wait = parseObject(wake.payload?.executionWait);
  const holdId = wait.recoveryActionId;
  if (typeof holdId !== "string" || wait.reason !== "execution_recovery" || wake.requestedByActorType !== "user") return null;
  const [source] = await tx.select({ id: heartbeatRuns.id, finishedAt: heartbeatRuns.finishedAt,
    named: sql<boolean>`${issueRecoveryActions.evidence} ?| array['runId', 'sourceRunId']` })
    .from(issueRecoveryActions).leftJoin(heartbeatRuns, and(
      eq(heartbeatRuns.companyId, wake.companyId), eq(boundRunIssueIdSql(), task.id),
      eq(heartbeatRuns.id, canonicalExecutionUuid(sql`coalesce(${issueRecoveryActions.evidence}->>'runId', ${issueRecoveryActions.evidence}->>'sourceRunId')`)),
    )).where(and(eq(issueRecoveryActions.companyId, task.companyId), eq(issueRecoveryActions.sourceIssueId, task.id),
      sql`${issueRecoveryActions.id}::text = ${holdId}`, eq(issueRecoveryActions.status, "resolved"))).for("share", { of: issueRecoveryActions });
  // A legacy comment can predate any run. Never treat a missing named
  // source, or a typed answer, as that legacy case.
  if (!source || (!source.finishedAt && (source.named || wake.payload?.interactionId || !wake.payload?.commentId))) return null;
  return { wakeId: wake.id, sourceRunId: source.id, kind: wake.payload?.interactionId ? "answer" : "comment", wait,
    originalReason: wake.reason, ...await returnedPersonRetry(tx, task.id, wake),
    status: task.status, statusVersion: task.statusVersion, lastStatusDecisionId: task.lastStatusDecisionId };
}

/** A returned wait is only a pointer. Verify the exact unstarted attempt and
 * its successful Retry, never a timestamp or Retry id from incoming payload. */
export async function returnedPersonRetry(tx: Db, issueId: string, wake: Wake) {
  const wait = parseObject(wake.payload?.executionWait);
  if (typeof wait.returnedRunId !== "string" || typeof wait.recoveryActionId !== "string" ||
      wait.reason !== "execution_recovery" || wake.requestedByActorType !== "user") return;
  const attempt = alias(heartbeatRuns, "returned_attempt");
  const [retry] = await tx.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId,
    contextSnapshot: sql<Record<string, unknown>>`jsonb_build_object('wakeReason', ${heartbeatRuns.contextSnapshot}->'wakeReason',
      'taskRetryRequestId', ${heartbeatRuns.contextSnapshot}->'taskRetryRequestId')` })
    .from(attempt).innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, wake.companyId), eq(heartbeatRuns.agentId, wake.agentId),
      eq(boundRunIssueIdSql(), issueId), eq(heartbeatRuns.status, "succeeded"),
      eq(heartbeatRuns.id, canonicalExecutionUuid(sql`${attempt.contextSnapshot}#>>'{savedPersonDecision,explicitRetryRunId}'`))))
    .where(and(eq(attempt.companyId, wake.companyId), eq(attempt.agentId, wake.agentId), eq(attempt.wakeupRequestId, wake.id),
      eq(attempt.id, canonicalExecutionUuid(sql`${wait.returnedRunId}::text`)), eq(attempt.status, "cancelled"),
      sql`${attempt.resultJson}->'savedReceiptReturned' = 'true'::jsonb and ${attempt.contextSnapshot}->>'issueId' = ${issueId}
        and ${attempt.contextSnapshot}#>>'{savedPersonDecision,wakeId}' = ${wake.id}
        and ${attempt.contextSnapshot}#>>'{savedPersonDecision,wait,recoveryActionId}' = ${wait.recoveryActionId}`));
  const at = retry && await explicitRetryAt(tx, retry, issueId);
  if (at) return { explicitRetryRunId: retry.id, explicitRetryAt: at };
}

/** The caller owns the task lock. A board resolution can leave both the status
 * and its version unchanged. A later run cannot erase an earlier Stop. */
export async function savedReceiptCurrent(tx: Db, task: Task, agentId: string, decision: SavedDecision,
  runId?: string, requireExecution = false): Promise<boolean> {
  if (task.assigneeAgentId !== agentId || ["done", "cancelled", "backlog"].includes(task.status) ||
      task.lastStatusDecisionId !== decision.lastStatusDecisionId) return false;
  if (decision.kind === "continuation" && (task.status === "blocked" || !["todo", "in_progress"].includes(decision.status))) return false;
  const checkedOut = runId && task.checkoutRunId === runId && task.status === "in_progress";
  if (task.status !== (checkedOut ? "in_progress" : decision.status) ||
      task.statusVersion !== (checkedOut ? dependencyCheckoutVersion(decision) : decision.statusVersion) ||
      (requireExecution && task.executionRunId !== runId)) return false;
  const [wake] = await tx.select({ requestedAt: agentWakeupRequests.requestedAt, payload: agentWakeupRequests.payload })
    .from(agentWakeupRequests).where(and(eq(agentWakeupRequests.id, decision.wakeId),
      eq(agentWakeupRequests.companyId, task.companyId), eq(agentWakeupRequests.agentId, agentId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${task.id}`,
      runId ? and(eq(agentWakeupRequests.runId, runId), inArray(agentWakeupRequests.status, ["queued", "claimed"]))
        : and(isNull(agentWakeupRequests.runId), eq(agentWakeupRequests.status, "deferred_issue_execution"))));
  if (!wake) return false;
  const cutoff = decision.explicitRetryAt ? new Date(decision.explicitRetryAt) : wake.requestedAt;
  if (decision.kind === "dependency" || task.status === "blocked") {
    const [veto] = await tx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, task.companyId), eq(issueRecoveryActions.sourceIssueId, task.id),
      eq(issueRecoveryActions.status, "resolved"), eq(issueRecoveryActions.outcome, "blocked"),
      or(sql`${issueRecoveryActions.id}::text = ${decision.wait?.recoveryActionId ?? null}`,
        sql`coalesce(${issueRecoveryActions.evidence}->>'runId', ${issueRecoveryActions.evidence}->>'sourceRunId') = ${decision.sourceRunId}`,
        task.status === "blocked" ? gte(issueRecoveryActions.resolvedAt, wake.requestedAt) : undefined),
    )).limit(1);
    if (veto) return false;
  }
  const stops = await tx.select({ status: heartbeatRuns.status, finishedAt: heartbeatRuns.finishedAt,
    resultJson: sql<Record<string, unknown>>`jsonb_build_object('cancellation', ${heartbeatRuns.resultJson}->'cancellation',
      'personStop', ${heartbeatRuns.resultJson}->'personStop')` }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, task.companyId), eq(boundRunIssueIdSql(), task.id),
    eq(heartbeatRuns.agentId, agentId),
    or(decision.sourceRunId ? eq(heartbeatRuns.id, decision.sourceRunId) : undefined,
      gte(heartbeatRuns.finishedAt, cutoff), isNull(heartbeatRuns.finishedAt)),
    sql`${heartbeatRuns.resultJson} ?| array['cancellation', 'personStop']`,
  ));
  for (const run of stops) {
    if (recordedUserStop(run) && (!run.finishedAt || cutoff <= userStopBoundaryAt(run)!)) return false;
    if (!personStopOutcome(run.resultJson)) continue;
    const pressed = parseObject(run.resultJson.personStop).requestedAt;
    if (typeof pressed !== "string" || !(cutoff.getTime() > Date.parse(pressed))) return false;
  }
  if (decision.kind === "continuation") {
    if (task.status === "blocked") return false;
    if (decision.recoveryActionId) {
      // A board-owned (provider-switch or other) hold on the action that released
      // this continuation supersedes its status-decision stamp. The stamp alone
      // must not let the run continue past a hold that now owns the task.
      const [hold] = await tx.select({ status: issueRecoveryActions.status, ownerType: issueRecoveryActions.ownerType,
        delivery: sql<string | null>`${issueRecoveryActions.evidence}->>'continuationDelivery'` })
        .from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, task.companyId),
          sql`${issueRecoveryActions.id}::text = ${decision.recoveryActionId}`)).limit(1);
      if (hold && (hold.ownerType === "board" || ["active", "escalated"].includes(hold.status) || hold.delivery === "invalidated")) return false;
    }
    return true;
  }
  if (decision.kind === "dependency") {
    const { listIssueDependencyReadinessMap } = await import("./issues.js");
    return (await listIssueDependencyReadinessMap(tx, task.companyId, [task.id])).get(task.id)?.isDependencyReady === true;
  }
  if (task.status !== "blocked") return true;
  return Boolean((decision.kind === "answer" && await agentBlockingQuestionState(tx, {
    companyId: task.companyId, issueId: task.id, agentId, context: wake.payload,
  })) || await hasCurrentDependencyBlock(tx, task.companyId, task.id));
}

/** Only the successful run of an actual person Retry can resume older input.
 * Never use the release time: another Stop since the click still wins. */
export async function explicitRetryAt(tx: Db, run: Omit<Run, "wakeupRequestId">, issueId: string) {
  const requestId = run.contextSnapshot?.taskRetryRequestId;
  if (typeof requestId !== "string" || run.contextSnapshot?.wakeReason !== "task_retry") return undefined;
  const [receipt] = await tx.select({ at: agentWakeupRequests.requestedAt }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
    eq(agentWakeupRequests.runId, run.id), eq(agentWakeupRequests.reason, "task_retry"),
    eq(agentWakeupRequests.requestedByActorType, "user"), eq(agentWakeupRequests.status, "coalesced"),
    sql`${agentWakeupRequests.id}::text = ${requestId} and ${agentWakeupRequests.payload}->>'issueId' = ${issueId}
      and ${agentWakeupRequests.payload}#>>'{taskRetry,generationId}' = ${requestId}
      and ${agentWakeupRequests.payload}#>>'{taskRetry,actorId}' = ${agentWakeupRequests.requestedByActorId}
      and ${agentWakeupRequests.payload}#>>'{taskRetry,initiatedBy}' is null`,
  ));
  return receipt?.at.toISOString();
}

export async function savedRunCurrent(tx: Db, run: Run, stage: "claim" | "checkout" | "dispatch") {
  // Fork: an automatic Pi follow-up may have been queued before a person was
  // asked. This is also called under the lock at launch and first-turn reservation.
  if (run.contextSnapshot?.piCutDecisionId && await piCutDecisionPending(tx, run.companyId, String(run.contextSnapshot.issueId))) return false;
  const decision = savedDecision(run);
  if (!decision) return true;
  const [task] = await tx.select({ id: issues.id, companyId: issues.companyId, status: issues.status, statusVersion: issues.statusVersion,
    lastStatusDecisionId: issues.lastStatusDecisionId, assigneeAgentId: issues.assigneeAgentId,
    executionRunId: issues.executionRunId, checkoutRunId: issues.checkoutRunId }).from(issues).where(and(
    eq(issues.companyId, run.companyId), eq(issues.id, String(run.contextSnapshot?.issueId)))).for("update");
  return !!task && await savedReceiptCurrent(tx, task, run.agentId, decision, run.id, stage !== "claim");
}

/** Only the run still bound to this receipt can hand it back. Never restore
 * input from a previous provider attempt on a re-dispatched run. */
export async function restoreSavedReceipt(tx: Db, run: typeof heartbeatRuns.$inferSelect, now: Date) {
  const decision = savedDecision(run);
  if (!decision || decision.kind === "continuation" || run.resultJson?.firstTurnDispatchCommitted || parseObject(run.usageJson?.budgetDispatch).handedOffAt) return null;
  // Retain only this run's own checkout transition. A later board edit must
  // not become a fresh grant just because we are returning the wake.
  const [owned] = decision.kind === "dependency" ? await tx.select({ version: issues.statusVersion }).from(issues).where(and(
    eq(issues.companyId, run.companyId), eq(issues.id, String(run.contextSnapshot?.issueId)),
    eq(issues.checkoutRunId, run.id), eq(issues.executionRunId, run.id), eq(issues.status, "in_progress"),
    eq(issues.assigneeAgentId, run.agentId), eq(issues.statusVersion, dependencyCheckoutVersion(decision)),
    sql`${issues.lastStatusDecisionId} is not distinct from ${decision.lastStatusDecisionId}`,
  )) : [];
  const issueId = String(run.contextSnapshot?.issueId);
  const recheck = owned && (await (await import("./issues.js")).listIssueDependencyReadinessMap(tx, run.companyId,
    [issueId])).get(issueId)?.isDependencyReady === false;
  const [saved] = await tx.update(agentWakeupRequests).set({ status: "deferred_issue_execution", runId: null,
    claimedAt: null, finishedAt: null, updatedAt: now, error: null,
    ...(decision.kind === "dependency" ? { reason: "issue_execution_deferred",
      ...(recheck ? { payload: sql`jsonb_set(${agentWakeupRequests.payload}, '{dependencyWait}', ${JSON.stringify({
        runId: decision.sourceRunId, statusVersion: owned.version, lastStatusDecisionId: decision.lastStatusDecisionId,
      })}::jsonb)` } : {}),
    } : {
      reason: decision.originalReason,
      payload: sql`jsonb_set(${agentWakeupRequests.payload}, '{executionWait}', ${JSON.stringify(decision.explicitRetryRunId
        ? { ...decision.wait, returnedRunId: run.id } : decision.wait)}::jsonb)`,
    }),
  }).where(and(eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
    eq(agentWakeupRequests.id, decision.wakeId), eq(agentWakeupRequests.runId, run.id),
    inArray(agentWakeupRequests.status, ["queued", "claimed"]))).returning({ id: agentWakeupRequests.id });
  return saved?.id ?? null;
}

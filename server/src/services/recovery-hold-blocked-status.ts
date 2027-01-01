import { and, asc, desc, eq, gt, isNull, or, sql } from "drizzle-orm";
import {
  activityLog,
  agentWakeupRequests,
  nativeRunResults,
  statusDecisions,
  workAssessments,
  type Db,
  type heartbeatRuns,
  issueRecoveryActions,
  type issues,
} from "@paperclipai/db";
import { logActivity } from "./activity-log.js";
import { issueService } from "./issues.js";
import { issueTreeControlService } from "./issue-tree-control.js";
import { nativeEffectiveRunTerminalStateSql } from "./native-runtime/native-accepted-outcome.js";
import { hasNewerIssueRun } from "./native-runtime/native-run-ownership.js";
import { isPersonOwnWakeSql } from "./person-own-wake.js";
import {
  nativeWorkspaceFinalizationBlockSchema,
  preservedResultHasStop,
} from "./native-runtime/preserved-native-result-finalization.js";

const object = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

/**
 * Whether the task's Blocked status still belongs to this recovery hold: its
 * own receipt names the current status version or, for holds saved before
 * receipts existed, this run's terminal failure set the block and nothing
 * changed it since. Otherwise a newer decision owns the block, and settling the
 * hold must keep it.
 */
export function holdOwnsBlockedStatus(
  action: Pick<typeof issueRecoveryActions.$inferSelect, "evidence" | "createdAt">,
  issue: Pick<typeof issues.$inferSelect, "id" | "status" | "statusVersion" | "lastStatusDecisionId" | "blockedTransitionAt">,
  run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "finishedAt"> & { errorCode?: string | null },
): boolean {
  const block = nativeWorkspaceFinalizationBlockSchema.safeParse(action.evidence.workspaceFinalizationBlock);
  // A native no-replay hold records the Blocked status version its run's failure set.
  const failureBlock = object(action.evidence.nativeFailureBlock);
  return issue.status === "blocked" && (block.success
    ? block.data.issueId === issue.id && block.data.runId === run.id
      && block.data.statusVersion === Number(issue.statusVersion) && block.data.priorDecisionId === issue.lastStatusDecisionId
    : action.evidence.nativeFailureBlock !== undefined
      ? failureBlock.runId === run.id && failureBlock.statusVersion === Number(issue.statusVersion)
      // Fork: the release of a review that the system stopped sets no Blocked without a receipt. Without one the block is
      // somebody else's, however close in time.
      : run.errorCode !== "github_review_superseded" && blockedBesideUnreceiptedHold(action, issue, run));
}

/** Fork: the task was blocked at about the time of a hold that carries no receipt of a block, and nothing decided its
 * status since. That is no proof of whose block it is: it may name the way on, but never undo the block. */
export function blockedBesideUnreceiptedHold(
  action: Pick<typeof issueRecoveryActions.$inferSelect, "evidence" | "createdAt">,
  issue: Pick<typeof issues.$inferSelect, "status" | "lastStatusDecisionId" | "blockedTransitionAt">,
  run: Pick<typeof heartbeatRuns.$inferSelect, "finishedAt">,
): boolean {
  const blockedAt = issue.blockedTransitionAt?.getTime();
  return issue.status === "blocked" && action.evidence.nativeFailureBlock === undefined
    && action.evidence.workspaceFinalizationBlock === undefined && issue.lastStatusDecisionId === null && blockedAt !== undefined
    && run.finishedAt !== null && blockedAt >= run.finishedAt.getTime() - 1_000 && blockedAt <= action.createdAt.getTime() + 60_000;
}

/** Fork: the version of the task's status that this run's failure noted on its hold, for a person's Retry or message that
 * waits. A click can also join a Retry that waits already, such as the server's own. Its record is then closed at once and
 * names that Retry, so it counts for as long as that one waits. Each edit of the blockers raises the version, but decides
 * nothing about the block. So the edits are followed back in the activity log, one by one. Any other step, or one that the
 * log doesn't show, is a decision of its own: then, and while nobody has asked, this is the version as it is. The caller
 * holds the task's lock. */
export async function statusVersionBeforeBlockerEdits(
  tx: Db,
  issue: Pick<typeof issues.$inferSelect, "id" | "companyId" | "status" | "statusVersion">,
  run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "createdAt" | "finishedAt">,
): Promise<number> {
  const current = issue.statusVersion;
  if (issue.status !== "blocked" || !run.finishedAt) return current;
  const [asked] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, issue.companyId), isNull(agentWakeupRequests.runId),
    or(eq(agentWakeupRequests.status, "deferred_issue_execution"), and(eq(agentWakeupRequests.status, "coalesced"),
      sql`exists (select 1 from agent_wakeup_requests waiting where waiting.company_id = ${issue.companyId}
        and waiting.payload->>'issueId' = ${issue.id} and waiting.status = 'deferred_issue_execution' and waiting.run_id is null
        and waiting.id::text = ${agentWakeupRequests.payload}#>>'{taskRetry,canonicalIntentId}')`)),
    or(gt(agentWakeupRequests.requestedAt, run.finishedAt), sql`${agentWakeupRequests.payload}#>>'{taskRetry,sourceRunId}' = ${run.id}`),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issue.id}`,
    isPersonOwnWakeSql({ id: sql`${agentWakeupRequests.id}`, companyId: sql`${agentWakeupRequests.companyId}`,
      requestedByActorType: sql`${agentWakeupRequests.requestedByActorType}`, payload: sql`${agentWakeupRequests.payload}`,
      idempotencyKey: sql`${agentWakeupRequests.idempotencyKey}` }))).limit(1);
  if (!asked) return current;
  const holds = await tx.select({ evidence: issueRecoveryActions.evidence }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, issue.companyId), eq(issueRecoveryActions.sourceIssueId, issue.id)));
  const noted = Math.max(...holds.flatMap(({ evidence }) => [evidence.workspaceFinalizationBlock, evidence.nativeFailureBlock,
    evidence.nativeBootstrapFailureBlock, evidence.legacyCancellationBlock]).map(object)
    .filter(block => block.runId === run.id).map(block => Number(block.statusVersion)));
  if (!(noted < current)) return current;
  const decides = sql`array['status', 'assigneeAgentId', 'assigneeUserId', 'unblockDescriptor']`;
  const edits = await tx.select({ to: sql<string>`${activityLog.details}#>>'{changes,statusVersion,to}'` }).from(activityLog).where(and(
    eq(activityLog.companyId, issue.companyId), eq(activityLog.entityType, "issue"), eq(activityLog.entityId, issue.id),
    eq(activityLog.action, "issue.updated"), gt(activityLog.createdAt, run.createdAt),
    sql`${activityLog.details} ? 'blockedByIssueIds' and not ${activityLog.details} ?| ${decides}
      and not ${activityLog.details}->'changes' ?| ${decides}`));
  const steps = new Set(edits.map(edit => Number(edit.to)));
  for (let version = current; version > noted; version--) if (!steps.has(version)) return current;
  return noted;
}

const RESTORABLE_PRIOR_STATUSES = new Set(["backlog", "todo", "in_progress", "in_review"]);
const UUID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

type RestorableIssueStatus = "backlog" | "todo" | "in_progress" | "in_review";

async function resolvePriorNonBlockedIssueStatus(
  tx: Db,
  scope: { companyId: string; issueId: string; runId: string },
  evidence: Record<string, unknown>,
): Promise<RestorableIssueStatus> {
  const [blockActivity] = await tx
    .select({
      previousStatus: sql<string | null>`${activityLog.details}->>'previousStatus'`,
    })
    .from(activityLog)
    .where(
      and(
        eq(activityLog.companyId, scope.companyId),
        eq(activityLog.entityType, "issue"),
        eq(activityLog.entityId, scope.issueId),
        eq(activityLog.runId, scope.runId),
        sql`${activityLog.details}->>'reason' = 'native_continuation_requires_reconciliation'`,
      ),
    )
    .orderBy(desc(activityLog.createdAt))
    .limit(1);
  if (blockActivity?.previousStatus && RESTORABLE_PRIOR_STATUSES.has(blockActivity.previousStatus)) {
    return blockActivity.previousStatus as RestorableIssueStatus;
  }
  const decisionId = typeof evidence.decisionId === "string" && UUID_PATTERN.test(evidence.decisionId)
    ? evidence.decisionId
    : null;
  if (decisionId) {
    const [decision] = await tx
      .select({ toStatus: statusDecisions.toStatus, fromStatus: statusDecisions.fromStatus })
      .from(statusDecisions)
      .where(
        and(
          eq(statusDecisions.id, decisionId),
          eq(statusDecisions.companyId, scope.companyId),
          eq(statusDecisions.issueId, scope.issueId),
        ),
      )
      .limit(1);
    if (decision?.toStatus && RESTORABLE_PRIOR_STATUSES.has(decision.toStatus)) {
      return decision.toStatus as RestorableIssueStatus;
    }
    if (decision?.fromStatus && RESTORABLE_PRIOR_STATUSES.has(decision.fromStatus)) {
      return decision.fromStatus as RestorableIssueStatus;
    }
  }
  const [assessment] = await tx
    .select({ priorIssueStatus: workAssessments.priorIssueStatus })
    .from(workAssessments)
    .where(
      and(
        eq(workAssessments.companyId, scope.companyId),
        eq(workAssessments.issueId, scope.issueId),
        eq(workAssessments.runId, scope.runId),
      ),
    )
    .orderBy(asc(workAssessments.createdAt))
    .limit(1);
  if (assessment?.priorIssueStatus && RESTORABLE_PRIOR_STATUSES.has(assessment.priorIssueStatus)) {
    return assessment.priorIssueStatus as RestorableIssueStatus;
  }
  return "in_progress";
}

export async function restoreOwnedNativeFailureBlock(
  tx: Db,
  input: {
    scope: { companyId: string; issueId: string; runId: string };
    actions: Array<Pick<typeof issueRecoveryActions.$inferSelect, "id" | "cause" | "evidence" | "createdAt">>;
    issue: Pick<
      typeof issues.$inferSelect,
      | "id"
      | "status"
      | "statusVersion"
      | "lastStatusDecisionId"
      | "blockedTransitionAt"
      | "assigneeAgentId"
      | "assigneeUserId"
      | "executionRunId"
      | "checkoutRunId"
      | "unblockDescriptor"
    >;
    run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "agentId" | "finishedAt" | "resultJson">;
    resultId: string;
  },
): Promise<void> {
  const { scope, actions, issue, run, resultId } = input;
  const ownedFailureBlockHold = actions.find(
    (action) =>
      action.cause === "workspace_finalization_failed" &&
      action.evidence.nativeFailureBlock !== undefined &&
      holdOwnsBlockedStatus(action, issue, run),
  );
  if (
    !ownedFailureBlockHold ||
    issue.assigneeAgentId !== run.agentId ||
    issue.assigneeUserId ||
    issue.executionRunId ||
    issue.checkoutRunId ||
    issue.unblockDescriptor ||
    preservedResultHasStop(run.resultJson)
  ) {
    return;
  }
  const [acceptedResult] = await tx
    .select({
      terminalState: nativeEffectiveRunTerminalStateSql(nativeRunResults.resultJson),
      disposition: sql<string | null>`${nativeRunResults.resultJson}#>>'{result,reportedWorkDisposition}'`,
    })
    .from(nativeRunResults)
    .where(
      and(
        eq(nativeRunResults.id, resultId),
        eq(nativeRunResults.companyId, scope.companyId),
        eq(nativeRunResults.issueId, scope.issueId),
        eq(nativeRunResults.runId, scope.runId),
        eq(nativeRunResults.schemaStatus, "accepted"),
      ),
    )
    .limit(1);
  if (
    acceptedResult?.terminalState !== "succeeded" ||
    acceptedResult.disposition === "blocked" ||
    (await hasNewerIssueRun(tx, scope)) ||
    (await issueTreeControlService(tx).getActivePauseHoldGate(scope.companyId, scope.issueId)) ||
    !(await issueService(tx).getDependencyReadiness(scope.issueId, tx)).isDependencyReady
  ) {
    return;
  }
  const targetStatus = await resolvePriorNonBlockedIssueStatus(tx, scope, ownedFailureBlockHold.evidence);
  const restored = await issueService(tx).update(issue.id, { status: targetStatus }, tx);
  if (!restored) return;
  await logActivity(tx, {
    companyId: scope.companyId,
    actorType: "system",
    actorId: "native-recovery-notices",
    action: "issue.updated",
    entityType: "issue",
    entityId: issue.id,
    agentId: run.agentId,
    runId: run.id,
    details: {
      status: targetStatus,
      previousStatus: "blocked",
      reason: "native_workspace_finalization_recovered",
      recoveryActionId: ownedFailureBlockHold.id,
      _previous: { status: "blocked" },
    },
  });
}

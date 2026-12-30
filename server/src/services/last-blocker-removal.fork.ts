import { isDeepStrictEqual } from "node:util";
import { and, desc, eq, inArray, isNull, or, sql } from "drizzle-orm";
import {
  activityLog, agentWakeupRequests, approvals, heartbeatRuns, issueApprovals, issueThreadInteractions, issues, statusDecisions, type Db,
} from "@paperclipai/db";
import { activeIssueInteractionCondition } from "./issue-question-context.js";
import { redactNativeResultText } from "../redaction.js";
import {
  buildIssueBlockersResolvedWakeStateKey,
  findExistingIssueBlockersResolvedWakeForReadyState,
  ISSUE_BLOCKERS_RESOLVED_WAKE_REASON,
} from "./issue-dependency-wakeups.js";
import { NATIVE_STATUS_COMMITTER_ACTOR_ID } from "./issue-rewake-throttle.js";
import { carriesPersonMessageSql } from "./pausing-new-messages.js";
import { queuedCommentIdsFromWakePayload, withQueuedCommentIdsInWakePayload } from "../lib/queued-comment-context.js";

type BlockedTask = Pick<typeof issues.$inferSelect, "id" | "companyId" | "status" | "assigneeAgentId" |
  "conversationAgentId" | "blockedTransitionAt" | "lastStatusDecisionId" | "unblockDescriptor">;

// Dispatch adapters import this module during server initialization. Load the
// services that depend on dispatch only when checking a particular removal.
async function latestBlock(tx: Db, companyId: string, issueId: string) {
  const { blockedStatusDetailsSql } = await import("./interruption-block-release.js");
  // A bare re-block can supersede a native decision without clearing its ID.
  // Read the latest block, not the latest block that happens to name dependencies.
  const [block] = await tx.select({ id: activityLog.id, actorType: activityLog.actorType, actorId: activityLog.actorId,
    details: activityLog.details, createdAt: activityLog.createdAt,
    blockedAt: sql<string | null>`${activityLog.details}#>>'{changes,blockedTransitionAt,to}'` }).from(activityLog).where(and(
    eq(activityLog.companyId, companyId), eq(activityLog.entityType, "issue"), eq(activityLog.entityId, issueId),
    inArray(activityLog.action, ["issue.created", "issue.updated"]), blockedStatusDetailsSql(activityLog.details),
  )).orderBy(desc(activityLog.createdAt), desc(activityLog.id)).limit(1);
  if (!block) return null;
  const [superseded] = await tx.select({ id: activityLog.id }).from(activityLog).where(and(
    eq(activityLog.companyId, companyId), eq(activityLog.entityType, "issue"), eq(activityLog.entityId, issueId),
    eq(activityLog.action, "kept_task_blocked"), sql`${activityLog.details}->>'blockActivityId' = ${block.id}`,
  )).limit(1);
  return superseded ? null : block;
}

/** Read the same current waits at release and through the final locked handoff.
 * A wake policy determines who resumes the task, not whether it is blocked. */
async function readyRemovalBlock(db: Db, companyId: string, issueId: string, phase: "release" | "delivery") {
  const { listIssueDependencyReadinessMap } = await import("./issues.js");
  const readiness = (await listIssueDependencyReadinessMap(db, companyId, [issueId])).get(issueId);
  if (!readiness || (phase === "release" && readiness.blockerIssueIds.length)) return null;
  const [interaction] = await db.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions).where(and(
    eq(issueThreadInteractions.companyId, companyId), eq(issueThreadInteractions.issueId, issueId),
    eq(issueThreadInteractions.status, "pending"), activeIssueInteractionCondition(),
  )).limit(1);
  if (interaction) return { waitFor: "interaction", blockerIssueIds: [] } as const;
  const [approval] = await db.select({ id: approvals.id }).from(issueApprovals)
    .innerJoin(approvals, eq(approvals.id, issueApprovals.approvalId)).where(and(
      eq(issueApprovals.companyId, companyId), eq(issueApprovals.issueId, issueId),
      eq(approvals.companyId, companyId), inArray(approvals.status, ["pending", "revision_requested"]),
    )).limit(1);
  if (approval) return { waitFor: "approval", blockerIssueIds: [] } as const;
  if (readiness.unresolvedBlockerCount > readiness.unresolvedBlockerIssueIds.length)
    return { waitFor: "requirement", blockerIssueIds: [] } as const;
  if (!readiness.isDependencyReady) return { waitFor: "dependencies", blockerIssueIds: readiness.unresolvedBlockerIssueIds } as const;
  return latestBlock(db, companyId, issueId);
}

async function dependencyBlockActivity(tx: Db, issue: BlockedTask) {
  const block = await readyRemovalBlock(tx, issue.companyId, issue.id, "release");
  if (!block || "waitFor" in block) return null;
  // A saved answer owns the next turn. Moving a started task to todo would
  // invalidate its typed continuation before the assignee can read it.
  const { hasQueuedInteractionResponse, isVerifiedDependencyInteractionResponse } = await import("./queued-interaction-response.js");
  if (await hasQueuedInteractionResponse(tx, issue.companyId, issue.id, issue.assigneeAgentId)) return null;
  // A claimed receipt can still be waiting for the agent's dispatch slot.
  if (issue.assigneeAgentId) {
    const responses = await tx.select({ context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, issue.companyId), eq(heartbeatRuns.issueId, issue.id),
      eq(heartbeatRuns.agentId, issue.assigneeAgentId), inArray(heartbeatRuns.status, ["queued", "running", "scheduled_retry"]),
      sql`${heartbeatRuns.contextSnapshot}->>'dependencyBlockedInteraction' = 'true'`,
    ));
    for (const { context } of responses) {
      if (await isVerifiedDependencyInteractionResponse(tx, {
        companyId: issue.companyId, issueId: issue.id, agentId: issue.assigneeAgentId, context,
      })) return null;
    }
  }
  return recordedDependencyBlock(tx, issue, block);
}

async function recordedDependencyBlock(tx: Db, issue: BlockedTask, block: NonNullable<Awaited<ReturnType<typeof latestBlock>>>) {
  const decision = block.details;
  if (!decision) return null;
  if (block.actorType === "system") {
    // The dispatch gate put this same task back on a new prerequisite.
    // A late approval, interaction or record requirement is not an edge.
    if (block.actorId === "run-dispatch" && decision.source === "dependency_wake_wait") {
      return decision.waitFor === "dependencies" && !issue.unblockDescriptor && !!issue.blockedTransitionAt &&
        issue.blockedTransitionAt.toISOString() === decision.blockedTransitionAt &&
        Array.isArray(decision.blockedByIssueIds) && decision.blockedByIssueIds.length > 0 ? block.id : null;
    }
    const owner = issue.unblockDescriptor?.owner;
    if (block.actorId !== NATIVE_STATUS_COMMITTER_ACTOR_ID || decision.source !== "native_status_decision" ||
        decision.reasonCode !== "durable_dependency_blocker_bound" || !issue.lastStatusDecisionId ||
        decision.decisionId !== issue.lastStatusDecisionId || !owner || owner === "board" ||
        !("agentId" in owner) || owner.agentId !== issue.assigneeAgentId) return null;
    // A descriptor-only edit need not change the decision ID or the owner.
    // Compare the complete projection written by commitNativeStatusDecision.
    const [record] = await tx.select({ json: statusDecisions.decisionJson }).from(statusDecisions).where(and(
      eq(statusDecisions.companyId, issue.companyId), eq(statusDecisions.issueId, issue.id),
      eq(statusDecisions.id, issue.lastStatusDecisionId), eq(statusDecisions.applicationState, "applied"),
      eq(statusDecisions.reasonCode, decision.reasonCode), eq(statusDecisions.toStatus, "blocked"),
    ));
    const descriptor = record?.json.unblockDescriptor;
    if (!descriptor || typeof descriptor !== "object" || !("action" in descriptor) || typeof descriptor.action !== "string") return null;
    return isDeepStrictEqual(issue.unblockDescriptor, { ...descriptor, action: redactNativeResultText(descriptor.action) })
      ? block.id : null;
  }
  // REST records the dependencies in the same activity as the transition.
  // A later relation edit alone does not turn a manual block into that decision.
  return (block.actorType === "user" || block.actorType === "agent") && decision.status === "blocked" &&
    // PostgreSQL defaults createdAt to transaction start, before the PATCH
    // sets blockedTransitionAt. Prefer the exact locked transition receipt.
    (!issue.blockedTransitionAt || (block.blockedAt ? block.blockedAt === issue.blockedTransitionAt.toISOString()
      : block.createdAt >= issue.blockedTransitionAt)) &&
    !issue.unblockDescriptor && !decision.unblockDescriptor &&
    Array.isArray(decision.blockedByIssueIds) && decision.blockedByIssueIds.length > 0 ? block.id : null;
}

/** The caller holds the issue lock. Open prerequisites alone do not prove
 * that dependencies still own the block on a saved answer. */
export async function hasCurrentDependencyBlock(tx: Db, companyId: string, issueId: string) {
  const block = await latestBlock(tx, companyId, issueId);
  if (!block) return false;
  const [issue] = await tx.select({ id: issues.id, companyId: issues.companyId, status: issues.status,
    assigneeAgentId: issues.assigneeAgentId, conversationAgentId: issues.conversationAgentId,
    blockedTransitionAt: issues.blockedTransitionAt, lastStatusDecisionId: issues.lastStatusDecisionId,
    unblockDescriptor: issues.unblockDescriptor }).from(issues).where(and(
    eq(issues.companyId, companyId), eq(issues.id, issueId), eq(issues.status, "blocked"),
  ));
  return Boolean(issue && await recordedDependencyBlock(tx, issue, block));
}

/** A board decision can reassert a block without writing issue.updated, and a
 * route can publish it after commit. Retire just the old authority under the
 * task lock; the age of the block and later dependency decisions are untouched. */
export async function invalidateDependencyBlock(tx: Db, issue: BlockedTask, actor: {
  userId?: string | null; agentId?: string | null;
}) {
  const actorId = actor.agentId ?? actor.userId;
  if (!actorId) return;
  const block = await latestBlock(tx, issue.companyId, issue.id);
  const retired = block && await recordedDependencyBlock(tx, issue, block) ? { blockActivityId: block.id } : null;
  if (!retired && !await runSinceKept(tx, issue)) return;
  await tx.insert(activityLog).values({ companyId: issue.companyId, entityType: "issue", entityId: issue.id,
    actorType: actor.agentId ? "agent" : "user", actorId, agentId: actor.agentId,
    action: "kept_task_blocked", details: retired ?? {} });
}

/** Somebody else than the assigned agent says what else the task waits for. The status and the blockers can stay as they
 * are, and the route publishes the edit after commit. The entry counts for as long as an action stands on the task.
 * True when a failed run still holds the task for its next attempt: like Blocked said again, this takes the task from it. */
export async function recordUnblockAction(tx: Db, issue: BlockedTask & Pick<typeof issues.$inferSelect, "executionRunId">,
  actor: { userId?: string | null; agentId?: string | null }): Promise<boolean> {
  const actorId = actor.agentId ?? actor.userId;
  if (!actorId || actor.agentId === issue.assigneeAgentId || !await runSinceKept(tx, issue, "action")) return false;
  await tx.insert(activityLog).values({ companyId: issue.companyId, entityType: "issue", entityId: issue.id,
    actorType: actor.agentId ? "agent" : "user", actorId, agentId: actor.agentId,
    action: "kept_task_blocked", details: { unblockDescriptor: true } });
  if (!issue.executionRunId) return false;
  const [failed] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, issue.companyId),
    eq(heartbeatRuns.id, issue.executionRunId), inArray(heartbeatRuns.status, ["failed", "timed_out", "interrupted"])));
  return failed !== undefined;
}

/** A run that failed since the last such decision can still go on. The status, and the time of the block, don't say
 * that somebody has decided again. */
async function runSinceKept(tx: Db, issue: BlockedTask, kind: "block" | "action" = "block") {
  const [run] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, issue.companyId), or(eq(heartbeatRuns.issueId, issue.id), eq(heartbeatRuns.nativeIssueId, issue.id)),
    sql`not exists (select 1 from ${activityLog} kept where kept.company_id = ${issue.companyId} and kept.entity_type = 'issue'
      and kept.entity_id = ${issue.id} and kept.action = 'kept_task_blocked' and kept.created_at > ${heartbeatRuns.createdAt}
      and (kept.details->'unblockDescriptor' is not null) = ${kind === "action"})`)).limit(1);
  return run !== undefined;
}

/** The caller holds the dependent's row lock and has removed these edges.
 * After commit neither completion nor recovery can discover the old graph. */
export async function releaseAfterLastBlockerRemoval(
  tx: Db,
  issue: BlockedTask,
  removedIds: string[],
) {
  const { companyId, id: issueId, assigneeAgentId: agentId } = issue;
  if (!removedIds.length || issue.status !== "blocked" || !agentId || issue.conversationAgentId) return;
  const blockActivityId = await dependencyBlockActivity(tx, issue);
  if (!blockActivityId) return;

  // Check company scope without locking the child. Native completion and the
  // removal serialize on the deleted relation, after their respective task locks.
  const blockers = await tx.select({ id: issues.id }).from(issues).where(and(
    eq(issues.companyId, companyId), inArray(issues.id, removedIds),
  ));
  if (blockers.length !== removedIds.length) return;

  // A person's message held while this dependency gate was closed stays owed
  // to the resolution wake that carries the task forward.
  const personMessageWakes = await tx.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId),
    inArray(agentWakeupRequests.status, ["queued", "deferred_issue_execution", "claimed"]),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
    carriesPersonMessageSql,
  ));
  const carriedCommentIds: string[] = [];
  for (const { payload } of personMessageWakes) {
    const context = payload?._paperclipWakeContext && typeof payload._paperclipWakeContext === "object" && !Array.isArray(payload._paperclipWakeContext)
      ? payload._paperclipWakeContext as Record<string, unknown> : {};
    const candidates = [
      ...queuedCommentIdsFromWakePayload(payload), payload?.commentId, payload?.wakeCommentId,
      context.wakeCommentId, context.commentId,
    ];
    for (const id of candidates) {
      if (typeof id === "string" && id && !carriedCommentIds.includes(id)) carriedCommentIds.push(id);
    }
  }
  const latestCarriedCommentId = carriedCommentIds[carriedCommentIds.length - 1];

  // Match the key a completion of this set would have used, not a generic empty set.
  const ready = { companyId, dependentIssueId: issueId, blockerIssueIds: removedIds, blockedTransitionAt: issue.blockedTransitionAt };
  const existingResolutionWake = await findExistingIssueBlockersResolvedWakeForReadyState(tx, ready);
  if (!existingResolutionWake) {
    // A real edit resets the failed-wake backoff, just like issue.blockers_updated.
    const { enqueueWake } = await import("./native-runtime/status-decision-committer.js");
    await enqueueWake({ tx, companyId, issueId, agentId, reason: ISSUE_BLOCKERS_RESOLVED_WAKE_REASON,
      idempotencyKey: buildIssueBlockersResolvedWakeStateKey(ready),
      payload: { resolvedBlockerIssueId: removedIds[0], blockerIssueIds: removedIds, mutation: "blocker_removed", blockActivityId,
        ...(latestCarriedCommentId ? { commentId: latestCarriedCommentId } : {}) },
      ...(carriedCommentIds.length ? { contextSnapshot: {
        wakeCommentIds: carriedCommentIds, wakeCommentId: latestCarriedCommentId, commentId: latestCarriedCommentId,
      } } : {}),
    });
  } else if (carriedCommentIds.length && ["queued", "deferred_issue_execution", "claimed"].includes(existingResolutionWake.status)) {
    const [existingWake] = await tx.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.id, existingResolutionWake.id),
    )).for("update");
    const existingPayload = existingWake?.payload ?? {};
    const existingIds = queuedCommentIdsFromWakePayload(existingPayload);
    const mergedIds = [...existingIds];
    for (const id of carriedCommentIds) if (!mergedIds.includes(id)) mergedIds.push(id);
    if (mergedIds.length > existingIds.length) {
      await tx.update(agentWakeupRequests).set({
        payload: withQueuedCommentIdsInWakePayload(existingPayload, mergedIds), updatedAt: new Date(),
      }).where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.id, existingResolutionWake.id)));
    }
  }
  // Release only the wait. The source run still owns checkout and execution.
  return { status: "todo", unblockDescriptor: null, blockedTransitionAt: null, blockedOwnerNotifiedAt: null } as const;
}

type Intent = Pick<typeof agentWakeupRequests.$inferSelect, "companyId" | "agentId" | "reason" | "payload" | "idempotencyKey" | "runId">;

export function isLastBlockerRemoval(intent: Intent) {
  return intent.reason === ISSUE_BLOCKERS_RESOLVED_WAKE_REASON && intent.payload?.mutation === "blocker_removed";
}

type RemovalRun = Pick<typeof heartbeatRuns.$inferSelect,
  "id" | "companyId" | "agentId" | "wakeupRequestId" | "contextSnapshot" | "retryOfRunId" | "scheduledRetryReason">;

/** A wake reason alone is not provenance. Only the exact system dispatch or
 * its automatic retry receipt can carry the removal's checkout restriction. */
export async function removalForRun(db: Db, run: RemovalRun) {
  const intentId = run.contextSnapshot?.nativeStatusWakeIntentId;
  if (!run.wakeupRequestId || typeof intentId !== "string") return null;
  const retry = run.retryOfRunId && run.scheduledRetryReason;
  if (!retry && run.contextSnapshot?.wakeReason !== ISSUE_BLOCKERS_RESOLVED_WAKE_REASON) return null;
  const [receipt] = await db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
    eq(agentWakeupRequests.id, run.wakeupRequestId), eq(agentWakeupRequests.runId, run.id),
    eq(agentWakeupRequests.requestedByActorType, "system"),
    retry ? and(
      isNull(agentWakeupRequests.requestedByActorId),
      sql`${agentWakeupRequests.payload}->>'retryOfRunId' = ${run.retryOfRunId}`,
      sql`${agentWakeupRequests.payload}->>'nativeStatusWakeIntentId' = ${intentId}`,
    ) : eq(agentWakeupRequests.requestedByActorId, `native-status-wake-dispatch:${intentId}`),
    sql`${agentWakeupRequests.payload}->>'mutation' = 'blocker_removed'`,
  ));
  return receipt ?? null;
}

/** Called under the scheduler's task lock before it transfers execution to
 * the retry and clears the parent's checkout. Never infer a checkout from status. */
export async function removalRetryPayload(db: Db, run: RemovalRun, issueId: string) {
  const source = await removalForRun(db, run);
  if (!source || source.payload?.issueId !== issueId) return;
  const [task] = await db.select({ checkout: issues.checkoutRunId }).from(issues).where(and(
    eq(issues.companyId, run.companyId), eq(issues.id, issueId), eq(issues.executionRunId, run.id),
    eq(issues.status, "in_progress"),
  ));
  return {
    mutation: "blocker_removed", blockActivityId: source.payload.blockActivityId,
    nativeStatusWakeIntentId: run.contextSnapshot?.nativeStatusWakeIntentId,
    removalCheckedOut: task?.checkout === run.id || (task?.checkout === null && source.payload.removalCheckedOut === true),
  };
}

/** The release cleared blockedTransitionAt. Its immutable activity still
 * distinguishes two releases of the same task with the same prerequisites. */
export async function removalStillCurrent(db: Db, intent: Intent, issueId: string) {
  return await removalReadiness(db, intent, issueId, "pending") === true;
}

/** At final dispatch distinguish a new durable wait from lost authority.
 * Only the former can put this run's own checkout back into blocked. */
export type RemovalWait = { waitFor: "dependencies" | "interaction" | "requirement" | "approval" | "unblock_action"; blockerIssueIds: readonly string[] };
export async function removalReadiness(db: Db, intent: Intent, issueId: string, phase: "pending" | "dispatch"): Promise<boolean | RemovalWait> {
  const blockActivityId = intent.payload?.blockActivityId;
  if (typeof blockActivityId !== "string" || intent.payload?.issueId !== issueId) return false;
  // A fresh todo has no execution lock until claim. After checkout, only
  // the successor holding the transferred lock can continue the preparation.
  const checkedOut = phase === "dispatch" || intent.payload.removalCheckedOut === true;
  const [task] = await db.select({ descriptor: issues.unblockDescriptor }).from(issues).where(and(
    eq(issues.companyId, intent.companyId), eq(issues.id, issueId),
    eq(issues.status, checkedOut ? "in_progress" : "todo"),
    phase === "dispatch" && intent.runId ? and(eq(issues.executionRunId, intent.runId), eq(issues.checkoutRunId, intent.runId))
      : intent.payload.retryOfRunId && intent.runId ? or(eq(issues.executionRunId, intent.runId),
        checkedOut ? undefined : isNull(issues.executionRunId)) : undefined,
    eq(issues.assigneeAgentId, intent.agentId), isNull(issues.conversationAgentId),
  ));
  if (!task) return false;
  const current = task.descriptor ? { waitFor: "unblock_action", blockerIssueIds: [] } as const
    : await readyRemovalBlock(db, intent.companyId, issueId, "delivery");
  if (!current) return false;
  const wait = "waitFor" in current;
  const block = wait ? await latestBlock(db, intent.companyId, issueId) : current;
  if (block?.id !== blockActivityId) return false;
  // The scheduler dispatches one request ID at a time. Leave a pending
  // child report its own turn with its authorized summary, not a bare wake.
  const { hasUnstartedChildReport } = await import("./native-runtime/native-child-completion-delivery.js");
  if (await hasUnstartedChildReport(db, { companyId: intent.companyId, issueId, agentId: intent.agentId })) return false;
  return wait ? current : true;
}

/** The caller owns the task lock. A real wait must survive the loss of its
 * wake, or stranded-work recovery can mistake the released todo for new work.
 * Pending delivery never takes the editing run's checkout or execution lease. */
export async function settleRemovalReadiness(tx: Db, intent: Intent, issueId: string, phase: "pending" | "dispatch") {
  const ready = await removalReadiness(tx, intent, issueId, phase);
  if (typeof ready === "boolean") return ready;
  const previousStatus = phase === "dispatch" || intent.payload?.removalCheckedOut === true ? "in_progress" : "todo";
  const [task] = await tx.update(issues).set({
    status: "blocked", blockedOwnerNotifiedAt: null, updatedAt: sql`statement_timestamp()`,
    blockedTransitionAt: sql`coalesce(${issues.blockedTransitionAt}, statement_timestamp())`,
    ...(phase === "dispatch" ? { checkoutRunId: null } : {}),
  }).where(and(eq(issues.companyId, intent.companyId), eq(issues.id, issueId), eq(issues.status, previousStatus),
    eq(issues.assigneeAgentId, intent.agentId),
    intent.runId ? or(eq(issues.executionRunId, intent.runId), phase === "pending" ? isNull(issues.executionRunId) : undefined) : undefined,
  )).returning({ blockedAt: issues.blockedTransitionAt });
  if (!task?.blockedAt) return false;
  await tx.insert(activityLog).values({ companyId: intent.companyId, entityType: "issue", entityId: issueId,
    action: "issue.updated", actorType: "system", actorId: "run-dispatch", runId: intent.runId, createdAt: sql`statement_timestamp()`,
    details: { source: "dependency_wake_wait", previousStatus, status: "blocked",
      blockedTransitionAt: task.blockedAt.toISOString(), waitFor: ready.waitFor, blockedByIssueIds: ready.blockerIssueIds } });
  return ready;
}

/** A backstop can have read the ready set before removal took the task lock.
 * Yield only when the exact ready key already belongs to a removal. */
export async function removalOwnsDependencyWake(tx: Pick<Db, "select">, companyId: string, key: string) {
  const [intent] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.idempotencyKey, key),
    eq(agentWakeupRequests.requestedByActorId, NATIVE_STATUS_COMMITTER_ACTOR_ID),
    sql`${agentWakeupRequests.payload}->>'mutation' = 'blocker_removed'`,
    inArray(agentWakeupRequests.status, ["queued", "claimed", "coalesced", "completed"]),
  )).limit(1);
  return Boolean(intent);
}

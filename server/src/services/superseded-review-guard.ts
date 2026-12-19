import { and, desc, eq, inArray, or, sql } from "drizzle-orm";
import {
  activityLog, agentWakeupRequests, chatActions, heartbeatRuns, issueRecoveryActions, issueRelations, issues, nativeRunFinalizations,
  statusDecisionEffects, toolInvocations, workspaceOperations, type Db,
} from "@paperclipai/db";
import { remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";
import { getSecretProvider } from "../secrets/provider-registry.js";
import { isServerSupersessionCancellation, supersededReviewPersonStop } from "./explicit-native-continuation.js";
import { isHumanGate } from "./fresh-continuation-fallback.js";
import { attributeBlock, BLOCK_ATTRIBUTION_WINDOW_MS, blockedStatusDetailsSql } from "./interruption-block-release.js";
import { holdOwnsBlockedStatus } from "./recovery-hold-blocked-status.js";
import { isAbandonedPreparedRemoteWorkspace } from "./remote-workspace-abandoned-preparation.js";
import { canAdoptNativeSourceRetention, isCapturePolicyRearmable, isExhaustedStopProofWait, readSystemRecovery,
  stopProofRearmsSpent } from "./system-recovery-state.js";
import { capturePolicyRearmPendingCondition, retainedSourceFallbackPendingCondition, stopProofRearmPendingCondition }
  from "./workspace-recovery-fallback-discovery.js";

/**
 * Ours: the one guard for settling the hold of a GitHub review the server stopped as superseded. Two settlements use it:
 * the recovery worker's, for a review whose prepared epoch was set aside with nothing to recover (`retired_epoch`,
 * workspace-recovery-fallback.ts), and the dispatch gate's, for the work that follows the review (`following_run`). Both
 * call it under the issue's, the run's and the hold's row locks (in that order) and act only on `settle`; anything else
 * leaves the hold exactly as it is.
 *
 * A settlement writes its own receipt (`supersededReviewSettlement` here, `supersededReview` at the gate) and keeps
 * `automaticRecovery` on the hold: replay `superseded`, so nothing ever replays the stopped review, or still `blocked`
 * while the task stays blocked: under a person's veto, or with the block kept for a person's message (`blockKept`). Either
 * way the hold keeps refusing automatic work until a person acts. A hold with either receipt is settled: neither
 * settlement touches it again, and the recovery worker never selects it again.
 */
export type SupersededReviewStage = "retired_epoch" | "following_run";
export type SupersededReviewVerdict =
  | { kind: "settle"; personVeto: boolean }
  | { kind: "defer"; reason: "person_stop_settling" }
  | { kind: "keep"; reason: "not_server_superseded" | "person_stop" | "not_no_replay_hold" | "person_owned" | "already_settled"
      | "owes_recovery_work" | "saved_work" | "person_input_waiting" | "uncertain_effect" };

/** The replay of a settled superseded review's hold: never replayed. */
export const SUPERSEDED_REVIEW_REPLAY = "superseded";

const object = (value: unknown): Record<string, unknown> => value && typeof value === "object" && !Array.isArray(value)
  ? value as Record<string, unknown> : {};

/** Whether a hold carries either settlement's receipt. */
export function isSettledSupersededReviewHold(evidence: Record<string, unknown>) {
  return evidence.supersededReviewSettlement !== undefined || evidence.supersededReview !== undefined;
}

/** SQL for the same: a hold with either receipt (for discovery and for fencing a stale write). */
export function settledSupersededReviewHoldSql() {
  return sql`(${issueRecoveryActions.evidence} ? 'supersededReviewSettlement' or ${issueRecoveryActions.evidence} ? 'supersededReview')`;
}

/** Whether the review saved its own work: a save at a run boundary ('final'). A first review's 'initial' seed is not its work. */
export async function reviewSavedItsWork(db: Db, run: typeof heartbeatRuns.$inferSelect) {
  const [saved] = await db.select({ id: workspaceOperations.id }).from(workspaceOperations).where(and(
    eq(workspaceOperations.companyId, run.companyId), eq(workspaceOperations.heartbeatRunId, run.id),
    eq(workspaceOperations.phase, "remote_workspace_snapshot"), eq(workspaceOperations.status, "succeeded"),
    sql`${workspaceOperations.metadata}->>'boundary' = 'final'`)).limit(1);
  return Boolean(saved);
}

/**
 * Whether a hold still owes work on the stopped run's files or a recheck: a pending continuation or fresh-continuation
 * recheck, saved-work recovery that is not complete, a native source retention adoption, a capture-policy re-arm or a
 * stop-proof re-arm. Two proofs say an unfinished save owes nothing: `retiredPreparedEpoch` (the review's prepared epoch was
 * set aside, so its source can never be verified), and an exhausted save the retained-hold fallback refused as
 * `workspace_authority_changed` for its current generation with no next check (a newer writer owns the workspace, nothing
 * touches it again, and its saved files stay).
 */
export function holdOwesRecoveryWork(evidence: Record<string, unknown>, options: { retiredPreparedEpoch?: boolean } = {}): boolean {
  if (evidence.freshContinuation !== undefined || evidence.continuationDelivery === "pending") return true;
  if (evidence.systemRecovery === undefined) return !options.retiredPreparedEpoch && (evidence.workspaceRestoreFailure !== undefined
    || evidence.workspaceRestoreRecovery !== undefined || evidence.workspaceRecovery !== undefined);
  const save = readSystemRecovery(evidence);
  if (!save) return true;
  if (save.state === "complete") return false;
  if (save.state === "exhausted" && (canAdoptNativeSourceRetention(save) || isCapturePolicyRearmable(save)
    || (isExhaustedStopProofWait(save) && !stopProofRearmsSpent(evidence)))) return true;
  if (options.retiredPreparedEpoch) return false;
  if (save.state !== "exhausted") return true;
  return !newerWriterOwnsWorkspace(evidence);
}

/** The retained-hold fallback's final refusal of this save's current generation: a newer writer owns the workspace. */
function newerWriterOwnsWorkspace(evidence: Record<string, unknown>) {
  const save = readSystemRecovery(evidence);
  const check = object(evidence.retainedSourceFallbackCheck);
  return Boolean(save) && save!.state === "exhausted" && check.reason === "workspace_authority_changed" && check.nextCheckAt === null
    && check.generationId === save!.generationId;
}

/** The review's workspace never left 'prepared': no sync of it was ever recorded. */
function preparedOnly(run: typeof heartbeatRuns.$inferSelect) {
  const reference = remoteWorkspaceRunReferenceSchema.safeParse(run.runnerProfileJson?.remoteWorkspace);
  return reference.success && reference.data.state === "prepared" && run.runnerProfileJson?.nativeWorkspaceSync == null;
}

/** Comment ids a saved wake carries (its own comment, its wake comments and its queued comments). */
function commentIdsOf(payload: Record<string, unknown>): string[] {
  const context = object(payload._paperclipWakeContext);
  const ids = [payload.commentId, payload.wakeCommentId, context.wakeCommentId,
    ...(Array.isArray(context.wakeCommentIds) ? context.wakeCommentIds : []),
    ...(Array.isArray(payload.queuedCommentIds) ? payload.queuedCommentIds : []),
    ...(Array.isArray(context.queuedCommentIds) ? context.queuedCommentIds : [])];
  return [...new Set(ids.filter((id): id is string => typeof id === "string" && id.length > 0))];
}

/**
 * A chat-inbound receipt carrying nothing but its own chat comment. The own comment is the saved chat action's (the receipt
 * shares its id), never read from the receipt's payload: a person's board comment that joins the receipt overwrites the
 * payload's commentId and leaves a coalesced pointer row, and the inbound owner requeues only the chat comment. Any other
 * comment id, or any pointer row, makes it mixed.
 */
export async function isPureChatInboundReceipt(tx: Db, wake: { companyId: string; id: string; idempotencyKey: string | null;
  payload: Record<string, unknown> | null }) {
  if (!wake.idempotencyKey?.startsWith("chat-inbound:")) return false;
  const [action] = await tx.select({ payload: chatActions.payload }).from(chatActions).where(and(
    eq(chatActions.companyId, wake.companyId), eq(chatActions.id, wake.id), eq(chatActions.kind, "inbound_wakeup")));
  const own = action && typeof action.payload.commentId === "string" ? action.payload.commentId : null;
  if (!own || commentIdsOf(wake.payload ?? {}).some(id => id !== own)) return false;
  const [joined] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, wake.companyId), eq(agentWakeupRequests.status, "coalesced"),
    sql`${agentWakeupRequests.payload}->>'coalescedIntoWakeupRequestId' = ${wake.id}`)).limit(1);
  return !joined;
}

/** A write the run made whose outcome is unknown: an API tool receipt not completed or not ok, or a non-read tool call left
 * executing, failed or timed out. Semantic control-plane receipts are written with their effect, so they are never uncertain. */
export async function uncertainExternalAction(db: Db, run: typeof heartbeatRuns.$inferSelect) {
  for (const receipt of Object.values(object(run.resultJson?.apiToolReceipts)).map(object)) {
    let result = object(receipt.result);
    if (receipt.encryptedResult) {
      try {
        result = object(JSON.parse(await getSecretProvider("local_encrypted").resolveVersion({ material: object(receipt.encryptedResult), externalRef: null })));
      } catch { return true; }
    }
    if (receipt.state !== "completed" || result.outcome === "unknown" || result.error === "api_outcome_unknown") return true;
    // A definite client rejection had no effect. Anything else that is not ok is unknown.
    const definiteRejection = result.ok === false && typeof result.status === "number" && result.status >= 400 && result.status < 500 && result.status !== 408;
    if (result.ok !== true && !definiteRejection) return true;
  }
  const [invocation] = await db.select({ id: toolInvocations.id }).from(toolInvocations).where(and(
    eq(toolInvocations.companyId, run.companyId), eq(toolInvocations.runId, run.id),
    sql`${toolInvocations.riskLevel} is distinct from 'read'`,
    inArray(toolInvocations.status, ["executing", "failed", "timed_out"]),
    sql`${toolInvocations.startedAt} is not null`)).limit(1);
  return Boolean(invocation);
}

/**
 * A person's veto on the task: it is blocked, and the block is not (or no longer only) the hold's own. A description of who
 * unblocks it, a block a person set (the activity that blocked it, as interruption-block-release.ts reads it), an open task
 * blocking it, or a block the hold does not own all keep it. Under a veto nothing is lifted or released automatically.
 */
export async function personVetoOnTask(tx: Db, hold: typeof issueRecoveryActions.$inferSelect, issue: typeof issues.$inferSelect,
  run: typeof heartbeatRuns.$inferSelect) {
  if (issue.status !== "blocked") return false;
  if (!holdOwnsBlockedStatus(hold, issue, run) || issue.unblockDescriptor) return true;
  const blockedAt = issue.blockedTransitionAt?.getTime();
  const [blockEntry] = blockedAt === undefined ? [] : await tx.select({ actorType: activityLog.actorType, actorId: activityLog.actorId,
    agentId: activityLog.agentId, details: activityLog.details }).from(activityLog).where(and(
    eq(activityLog.companyId, issue.companyId), eq(activityLog.entityType, "issue"), eq(activityLog.entityId, issue.id),
    sql`${activityLog.createdAt} between ${new Date(blockedAt - BLOCK_ATTRIBUTION_WINDOW_MS).toISOString()}::timestamptz
      and ${new Date(blockedAt + BLOCK_ATTRIBUTION_WINDOW_MS).toISOString()}::timestamptz`,
    blockedStatusDetailsSql(activityLog.details))).orderBy(desc(activityLog.createdAt)).limit(1);
  if (attributeBlock(blockEntry, issue.assigneeAgentId) === "user") return true;
  const [openBlocker] = await tx.select({ id: issueRelations.id }).from(issueRelations)
    .innerJoin(issues, and(eq(issues.id, issueRelations.issueId), eq(issues.companyId, issueRelations.companyId)))
    .where(and(eq(issueRelations.companyId, issue.companyId), eq(issueRelations.relatedIssueId, issue.id),
      eq(issueRelations.type, "blocks"), sql`${issues.status} not in ('done', 'cancelled')`)).limit(1);
  return Boolean(openBlocker);
}

/** The guard. The caller holds the issue's, the run's and the hold's row locks and passes the rows it read under them. */
export async function supersededReviewSettleVerdict(tx: Db, input: { hold: typeof issueRecoveryActions.$inferSelect;
  run: typeof heartbeatRuns.$inferSelect; issue: typeof issues.$inferSelect; stage: SupersededReviewStage }): Promise<SupersededReviewVerdict> {
  const { hold, run, issue, stage } = input;
  // The run: the server's own supersession, with no person's Stop. A Stop still settling is decided once it settles.
  if (!isServerSupersessionCancellation(run)) return { kind: "keep", reason: "not_server_superseded" };
  const stop = supersededReviewPersonStop(run);
  if (stop === "stopped") return { kind: "keep", reason: "person_stop" };
  if (stop === "settling") return { kind: "defer", reason: "person_stop_settling" };
  // The hold: the system's own no-replay write for this run, no person's, and not settled by either settlement.
  const evidence = hold.evidence as Record<string, unknown>;
  const automatic = evidence.automaticRecovery === undefined ? null : object(evidence.automaticRecovery);
  if (evidence.runId !== run.id || (automatic && (automatic.runId !== run.id || automatic.replay !== "blocked"))
    || (!automatic && stage === "following_run")) return { kind: "keep", reason: "not_no_replay_hold" };
  if (hold.ownerUserId || isHumanGate(hold)) return { kind: "keep", reason: "person_owned" };
  if (isSettledSupersededReviewHold(evidence)) return { kind: "keep", reason: "already_settled" };
  // The review's own saved work keeps its recovery, except at the gate when no recovery can ever complete (a newer writer owns
  // the workspace, and the saved files stay in their snapshot).
  const savedWork = await reviewSavedItsWork(tx, run);
  if (savedWork && (stage === "retired_epoch" || !newerWriterOwnsWorkspace(evidence))) return { kind: "keep", reason: "saved_work" };
  // Owed recovery work, with the worker's own pending predicates read under the hold's lock.
  const retiredPreparedEpoch = stage === "retired_epoch" && !savedWork && preparedOnly(run) && await isAbandonedPreparedRemoteWorkspace(tx, run);
  if (stage === "retired_epoch" && !retiredPreparedEpoch) return { kind: "keep", reason: "owes_recovery_work" };
  if (holdOwesRecoveryWork(evidence, { retiredPreparedEpoch })) return { kind: "keep", reason: "owes_recovery_work" };
  const [pending] = await tx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, hold.companyId), eq(issueRecoveryActions.id, hold.id),
    or(retainedSourceFallbackPendingCondition(), stopProofRearmPendingCondition(), capturePolicyRearmPendingCondition())));
  if (pending) return { kind: "keep", reason: "owes_recovery_work" };
  // A person's input saved behind the task is the worker's own obligation; a pure chat-inbound receipt (the newer review's
  // request) is not. A system-actor chat receipt can carry a person's joined comment too. Ours: at the recovery settlement
  // of a retired epoch whose block is the hold's own (no person's veto), the settlement keeps the block for that input
  // instead, and the input continues the task, whenever it was written (supersededReviewKeptBlock).
  const personVeto = await personVetoOnTask(tx, hold, issue, run);
  const blockKeptForInput = stage === "retired_epoch" && issue.status === "blocked" && !personVeto;
  const waiting = await tx.select({ id: agentWakeupRequests.id, idempotencyKey: agentWakeupRequests.idempotencyKey,
    payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, hold.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
    or(eq(agentWakeupRequests.requestedByActorType, "user"), sql`coalesce(${agentWakeupRequests.idempotencyKey}, '') like 'chat-inbound:%'`),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issue.id}`));
  for (const wake of waiting) {
    if (!blockKeptForInput && !await isPureChatInboundReceipt(tx, { companyId: hold.companyId, ...wake }))
      return { kind: "keep", reason: "person_input_waiting" };
  }
  // Pending or uncertain external effects keep their reconciliation fence.
  if (await uncertainExternalAction(tx, run)) return { kind: "keep", reason: "uncertain_effect" };
  const [coordinator] = await tx.select({ decisionId: nativeRunFinalizations.decisionId }).from(nativeRunFinalizations)
    .where(and(eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.runId, run.id)));
  if (coordinator?.decisionId) {
    const [effect] = await tx.select({ id: statusDecisionEffects.id }).from(statusDecisionEffects).where(and(
      eq(statusDecisionEffects.companyId, run.companyId), eq(statusDecisionEffects.issueId, issue.id),
      eq(statusDecisionEffects.decisionId, coordinator.decisionId), inArray(statusDecisionEffects.deliveryState, ["pending", "failed"])))
      .limit(1);
    if (effect) return { kind: "keep", reason: "uncertain_effect" };
  }
  return { kind: "settle", personVeto };
}

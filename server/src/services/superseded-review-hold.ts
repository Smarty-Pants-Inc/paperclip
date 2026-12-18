import { and, eq, inArray, or, sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { agentWakeupRequests, heartbeatRuns, issueRecoveryActions, nativeRunFinalizations, statusDecisionEffects } from "@paperclipai/db";
import { uncertainExternalAction } from "./workspace-recovery-fallback.js";
import { EXECUTION_RECONCILIATION_CAUSES } from "@paperclipai/shared";
import { persistActivity } from "./activity-log.js";
import { capturePolicyRearmPendingCondition, retainedSourceFallbackPendingCondition, stopProofRearmPendingCondition }
  from "./workspace-recovery-fallback-discovery.js";
import { isHumanGate } from "./fresh-continuation-fallback.js";
import { canAdoptNativeSourceRetention, isCapturePolicyRearmable, isExhaustedStopProofWait, readSystemRecovery,
  stopProofRearmsSpent } from "./system-recovery-state.js";

/**
 * Whether a hold still owes work on the stopped run's files or a recheck. Saved-work recovery owes it while it is
 * scheduled, running or awaiting evidence. An exhausted save owes it unless the retained-hold fallback refused it as
 * `workspace_authority_changed` for its current generation with no next check (due or overdue still owes): a newer
 * writer owns the workspace and is never touched, so nothing acts on that save again. Native source retention
 * adoption, a capture-policy re-arm and a stop-proof re-arm owe it too. So do a restore or export obligation with no
 * saved-work recovery yet, a pending continuation and, except for a superseded review's source, a fresh-continuation
 * recheck. The caller adds, under the hold's row lock, the recovery worker's own pending predicates, a person's input
 * waiting behind the task, and the source run's pending or uncertain external effects.
 */
export function holdOwesRecoveryWork(evidence: Record<string, unknown>, options: { supersededSource?: boolean } = {}): boolean {
  const object = (value: unknown) => value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
  if (evidence.freshContinuation !== undefined || evidence.continuationDelivery === "pending") return true;
  // A fresh-continuation recheck can never act on a superseded review (continueFreshInTransaction refuses that source),
  // so for one it is orphaned, not owed: the settlement retires it.
  if (!options.supersededSource
    && ["exact_recovery_pending", "backoff"].includes(String(object(evidence.freshContinuationCheck).kind))) return true;
  if (evidence.systemRecovery === undefined) return evidence.workspaceRestoreFailure !== undefined
    || evidence.workspaceRestoreRecovery !== undefined || evidence.workspaceRecovery !== undefined;
  const save = readSystemRecovery(evidence);
  if (!save) return true;
  if (save.state === "complete") return false;
  if (save.state !== "exhausted") return true;
  if (canAdoptNativeSourceRetention(save) || isCapturePolicyRearmable(save)
    || (isExhaustedStopProofWait(save) && !stopProofRearmsSpent(evidence))) return true;
  // Only one refusal ends the save's claim: the workspace now has a newer writer, which nothing ever touches, so the
  // stopped run's unsaved changes can no longer be read from it. It must be final (no next check, due or not) and
  // recorded for this save's current generation. Any other refusal stays with its owner. The caller also applies
  // the fallback's own pending predicate under the hold's lock (late lease evidence reopens a final check).
  const check = object(evidence.retainedSourceFallbackCheck);
  return check.reason !== "workspace_authority_changed" || check.nextCheckAt !== null
    || check.generationId !== save.generationId;
}

/** The replay value of a reconciliation hold whose source was a GitHub review the system stopped as superseded. */
export const SUPERSEDED_REVIEW_REPLAY = "superseded";

/**
 * A GitHub review the system stopped because a newer review was queued (`github_review_superseded`) is never
 * continued: a continuation would deliver the old review to an old head. Recovery settles its hold under the
 * no-replay policy (`replay: "blocked"`) and leaves the task as it was, since the newer review owns the work. A
 * blocked-replay hold, however, blocks every later run of the task, so the newer review's own run was cancelled by
 * the dispatch gate (`execution_reconciliation_required`), and so was each run after it: the task sat in todo until
 * a person continued it.
 *
 * The run about to execute is that following work. This settles the hold as superseded, with a receipt naming
 * the source run and the following run, so the task proceeds. Nothing replays: the superseded run itself is never
 * resumed, retried or continued, and a run that retries it is not a following run (its caller passes it to no one).
 * Only a hold that is exactly the system's no-replay settlement of that superseded run is changed; a person's
 * decision, a hold that is still open, or a hold on any other run is left to its owner.
 */
export async function settleSupersededReviewHold(tx: Db, input: {
  companyId: string; issueId: string; recoveryActionId: string; sourceRunId: string; followingRunId: string; now: Date;
}): Promise<boolean> {
  const { companyId, issueId, recoveryActionId, sourceRunId, followingRunId, now } = input;
  if (sourceRunId === followingRunId) return false;
  const [source] = await tx.select({ status: heartbeatRuns.status, errorCode: heartbeatRuns.errorCode })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, sourceRunId)));
  if (source?.status !== "cancelled" || source.errorCode !== "github_review_superseded") return false;
  const [hold] = await tx.select().from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.id, recoveryActionId),
    eq(issueRecoveryActions.sourceIssueId, issueId))).for("update");
  // Exactly the system's own no-replay write for this superseded run, replay blocked, outcome of its actions unknown:
  // the settlement pass's (execution-recovery-resolution.ts, resolved as cancelled) or the run's native-workspace hold
  // (legacy-execution-recovery.ts, resolved as blocked, fingerprint `native-workspace:<run>`). Never a person's hold
  // or decision, and never a hold that still owes recovery work (holdOwesRecoveryWork).
  const systemWrite = hold?.outcome === "cancelled" || (hold?.outcome === "blocked" && hold.fingerprint === `native-workspace:${sourceRunId}`);
  if (!hold || hold.status !== "resolved" || !systemWrite || isHumanGate(hold)
    || !(EXECUTION_RECONCILIATION_CAUSES as readonly string[]).includes(hold.cause)) return false;
  const evidence = hold.evidence as Record<string, unknown>;
  const automatic = evidence.automaticRecovery as Record<string, unknown> | undefined;
  if (evidence.runId !== sourceRunId || !automatic || automatic.replay !== "blocked" || automatic.actionOutcome !== "unknown"
    || typeof automatic.policy !== "string" || !automatic.policy.startsWith("preserve_without_replay_") || automatic.runId !== sourceRunId
    || evidence.explicitUserContinuation || evidence.executionReconciliation || evidence.ownerGoneAttestation
    || holdOwesRecoveryWork(evidence, { supersededSource: true })) return false;
  // The recovery worker's own discovery predicates, read under the hold's row lock: a fallback check still pending
  // (any next check, a changed generation, or lease evidence after the last check) or a re-arm still pending.
  const [pending] = await tx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.id, recoveryActionId),
    or(retainedSourceFallbackPendingCondition(), stopProofRearmPendingCondition(), capturePolicyRearmPendingCondition())));
  if (pending) return false;
  // A person's input saved behind the task (a deferred user wake) is the worker's own obligation: it reconsiders the
  // hold, even after a final refusal, and resumes that input (workspace-recovery.ts, waitingInput). The hold stays.
  // A saved inbound chat delivery (the newer review's request) is not: its inbound owner releases it once the hold is
  // settled and the task is free (newerReviewWaiting), whichever actor type it carries.
  const [waitingInput] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
    eq(agentWakeupRequests.requestedByActorType, "user"), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
    sql`coalesce(${agentWakeupRequests.idempotencyKey}, '') not like 'chat-inbound:%'`)).limit(1);
  if (waitingInput) return false;
  // Pending or uncertain external effects of the stopped run keep their reconciliation fence. The fallback refuses
  // workspace_authority_changed before it reaches these checks, so they are made here: a status decision effect
  // still pending or failed, or a write (API receipt or non-read tool call) whose outcome is unknown.
  const [sourceRun] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
    eq(heartbeatRuns.id, sourceRunId)));
  if (!sourceRun || await uncertainExternalAction(tx, sourceRun)) return false;
  const [coordinator] = await tx.select({ decisionId: nativeRunFinalizations.decisionId }).from(nativeRunFinalizations)
    .where(and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, sourceRunId)));
  if (coordinator?.decisionId) {
    const [effect] = await tx.select({ id: statusDecisionEffects.id }).from(statusDecisionEffects).where(and(
      eq(statusDecisionEffects.companyId, companyId), eq(statusDecisionEffects.issueId, issueId),
      eq(statusDecisionEffects.decisionId, coordinator.decisionId), inArray(statusDecisionEffects.deliveryState, ["pending", "failed"])))
      .limit(1);
    if (effect) return false;
  }
  const supersededReview = { sourceRunId, followingRunId, settledAt: now.toISOString() };
  await tx.update(issueRecoveryActions).set({
    // An orphaned fresh-continuation recheck is retired with the hold, without replay; the receipt keeps it.
    evidence: sql`(${issueRecoveryActions.evidence} - 'freshContinuationCheck') || ${JSON.stringify({
      automaticRecovery: { ...automatic, replay: SUPERSEDED_REVIEW_REPLAY },
      supersededReview: { ...supersededReview, ...(evidence.freshContinuationCheck ? { retiredCheck: evidence.freshContinuationCheck } : {}) },
    })}::jsonb`,
    updatedAt: now,
  }).where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.id, recoveryActionId)));
  await persistActivity(tx, {
    companyId, actorType: "system", actorId: "execution-recovery", action: "issue.execution_recovery_settled",
    entityType: "issue", entityId: issueId, runId: followingRunId,
    details: { recoveryActionId, outcome: "superseded", replay: "not_needed", ...supersededReview },
  });
  return true;
}

/**
 * Whether a run carries on from `sourceRunId` rather than following it: a retry, resume, continuation or replacement
 * of that run names it (as `retryOfRunId`, or anywhere in its wake context or runner profile, such as `previousRunId`
 * or a fresh continuation's `sourceRunId`). A run id is a UUID, so a mention is exact. A same-run resume is the run
 * itself and is refused by the caller.
 */
export function runCarriesOnFrom(run: { id: string; retryOfRunId: string | null; contextSnapshot: unknown;
  runnerProfileJson?: unknown }, sourceRunId: string): boolean {
  return run.id === sourceRunId || run.retryOfRunId === sourceRunId
    || JSON.stringify(run.contextSnapshot ?? {}).includes(sourceRunId)
    || JSON.stringify(run.runnerProfileJson ?? {}).includes(sourceRunId);
}

/** A hold this task's superseded review keeps once following work settled it, when `run` carries on from that review:
 * the hold still refuses it. */
export async function supersededReviewHoldRefusing(tx: Db, input: { companyId: string; issueId: string;
  run: Parameters<typeof runCarriesOnFrom>[0] }) {
  const holds = await tx.select({ id: issueRecoveryActions.id, evidence: issueRecoveryActions.evidence }).from(issueRecoveryActions)
    .where(and(eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.sourceIssueId, input.issueId),
      sql`${issueRecoveryActions.evidence}->'automaticRecovery'->>'replay' = ${SUPERSEDED_REVIEW_REPLAY}`));
  return holds.find(hold => typeof hold.evidence.runId === "string" && runCarriesOnFrom(input.run, hold.evidence.runId)) ?? null;
}

/** Whether a run is a GitHub review the system stopped as superseded. */
export async function isSupersededReviewSource(tx: Db, input: { companyId: string; runId: string }) {
  const [run] = await tx.select({ status: heartbeatRuns.status, errorCode: heartbeatRuns.errorCode }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId)));
  return run?.status === "cancelled" && run.errorCode === "github_review_superseded";
}

/**
 * The newer review's saved request: the task's deferred inbound chat wake (`chat-inbound:` key) with its own comment.
 * Only its inbound owner releases it (resumeDeferredChatWake, from the deferred-execution receipt pass), which
 * re-authorizes the source and queues a run that carries the NEW delivery. A run without a message of its own would
 * instead inherit the task's continuation identity, the superseded run's, and so the old delivery.
 */
export async function newerReviewWaiting(tx: Db, input: { companyId: string; issueId: string }) {
  const [wake] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`,
    sql`coalesce(${agentWakeupRequests.idempotencyKey}, '') like 'chat-inbound:%'`,
    sql`jsonb_typeof(${agentWakeupRequests.payload} #> '{_paperclipWakeContext,wakeCommentIds}') = 'array'`,
    sql`${agentWakeupRequests.payload} #> '{_paperclipWakeContext,wakeCommentIds}' <> '[]'::jsonb`)).limit(1);
  return wake ?? null;
}

/** Whether a run carries a message of its own (a comment, queued comments or an interaction), so it does not inherit
 * the task's continuation identity. */
export function runHasOwnMessage(contextSnapshot: Record<string, unknown>): boolean {
  const list = (value: unknown) => Array.isArray(value) && value.some(item => typeof item === "string" && item.length > 0);
  const text = (value: unknown) => typeof value === "string" && value.length > 0;
  return text(contextSnapshot.wakeCommentId) || text(contextSnapshot.commentId) || list(contextSnapshot.wakeCommentIds)
    || list(contextSnapshot.queuedCommentIds) || text(contextSnapshot.interactionId) || Boolean(contextSnapshot.durableChatRequest);
}

/** A hold of this task already settled for a superseded review (the newest). */
export async function settledSupersededHoldOnIssue(tx: Db, input: { companyId: string; issueId: string }) {
  const [hold] = await tx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.sourceIssueId, input.issueId),
    sql`${issueRecoveryActions.evidence}->'automaticRecovery'->>'replay' = ${SUPERSEDED_REVIEW_REPLAY}`))
    .orderBy(sql`${issueRecoveryActions.updatedAt} desc`).limit(1);
  return hold?.id ?? null;
}
